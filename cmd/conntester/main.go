package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	_ "github.com/ClickHouse/clickhouse-go/v2"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"
)

const (
	// Metric names
	attemptCountMetric      = "chalk.conntester.attempt_count"
	connectionLatencyMetric = "chalk.conntester.duration"
	queryLatencyMetric      = "chalk.conntester.test_query_duration"

	// Default timeout in seconds
	defaultTimeout = 5
)

type DatabaseConnection struct {
	db         *sql.DB
	dbType     string
	query      string
	persistent bool
}

func main() {
	// Parse command line arguments
	configFile := flag.String("config", "", "Configuration file path")
	connectionName := flag.String("connection", "", "Connection name from config file")
	pgURI := flag.String("uri", "", "Database connection URI (for backward compatibility)")
	dbType := flag.String("type", "postgres", "Database type: postgres, clickhouse or mysql")
	query := flag.String("query", "SELECT 1", "Query to execute for testing")
	timeout := flag.Int("timeout", defaultTimeout, "Connection timeout in seconds")
	statsdAddr := flag.String("statsd", "127.0.0.1:8125", "StatsD server address")
	repeat := flag.Float64("repeat", 0, "Repeat delay in seconds (0 = no repeat, default 1 second if used without value)")
	tags := flag.String("tags", "", "Custom tags in format k:v,k:v to add to metrics")
	persistent := flag.Bool("persistent", false, "Keep connection open between tests")
	flag.Parse()

	// Parse custom tags early since we might need to append to them
	customTags := parseTags(*tags)

	var conn Connection
	
	// Check if using config file
	if *configFile != "" {
		if *connectionName == "" {
			fmt.Println("Error: Connection name is required when using config file")
			flag.Usage()
			os.Exit(1)
		}

		config, err := loadConfig(*configFile)
		if err != nil {
			log.Fatalf("Failed to load config: %v", err)
		}

		// Find the connection in config
		found := false
		for _, c := range config.Connections {
			if c.Name == *connectionName {
				conn = c
				found = true
				break
			}
		}

		if !found {
			log.Fatalf("Connection '%s' not found in config file", *connectionName)
		}

		// Add connection name to tags
		customTags = append(customTags, fmt.Sprintf("connection:%s", conn.Name))
	} else {
		// Use command line arguments (backward compatibility)
		if *pgURI == "" {
			fmt.Println("Error: Database URI is required")
			flag.Usage()
			os.Exit(1)
		}

		conn = Connection{
			Name:       "cli",
			URI:        *pgURI,
			Type:       *dbType,
			Query:      *query,
			Timeout:    time.Duration(*timeout) * time.Second,
			Persistent: *persistent,
		}
	}

	// Initialize StatsD client
	client, err := statsd.New(*statsdAddr)
	if err != nil {
		log.Fatalf("Failed to initialize StatsD client: %v", err)
	}
	defer client.Close()

	// Set client namespace prefix
	client.Namespace = ""

	// Create database connection wrapper
	dbConn := &DatabaseConnection{
		dbType:     conn.Type,
		query:      conn.Query,
		persistent: conn.Persistent,
	}

	// Test the connection once or repeatedly
	if *repeat > 0 || (conn.Interval > 0) {
		// Use interval from config if available, otherwise use repeat flag
		delay := *repeat
		if conn.Interval > 0 {
			delay = conn.Interval.Seconds()
		} else if delay < 0.001 {
			delay = 1.0
		}
		
		fmt.Printf("Starting repeated connection tests every %.3f seconds...\n", delay)
		ticker := time.NewTicker(time.Duration(delay * float64(time.Second)))
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				runConnectionTest(dbConn, conn.URI, int(conn.Timeout.Seconds()), client, customTags)
			}
		}
	} else {
		success, _ := runConnectionTest(dbConn, conn.URI, int(conn.Timeout.Seconds()), client, customTags)

		if success {
			os.Exit(0)
		} else {
			os.Exit(1)
		}
	}
}

func openDatabase(dbType, uri string) (*sql.DB, error) {
	switch dbType {
	case "clickhouse":
		// Parse ClickHouse connection string
		return sql.Open("clickhouse", uri)
	case "postgres":
		return sql.Open("postgres", uri)
	case "mysql":
		return sql.Open("mysql", uri)
	default:
		return nil, fmt.Errorf("unsupported database type: %s", dbType)
	}
}

func testConnection(dbConn *DatabaseConnection, uri string, timeoutSeconds int, client *statsd.Client, customTags []string) (bool, time.Duration, time.Duration) {
	// Create a context with timeout
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(timeoutSeconds)*time.Second)
	defer cancel()

	// Record start time
	startTime := time.Now()

	var err error
	
	// Open connection if not persistent or if connection is nil
	if !dbConn.persistent || dbConn.db == nil {
		dbConn.db, err = openDatabase(dbConn.dbType, uri)
		if err != nil {
			log.Printf("Failed to create database connection: %v", err)
			
			// Emit failure metric
			tags := makeTagsWithStatus(customTags, "failure")
			if emitErr := client.Incr(attemptCountMetric, tags, 1); emitErr != nil {
				log.Printf("Failed to emit failure metric: %v", emitErr)
			}
			return false, time.Since(startTime), 0
		}
		
		// Close connection after test if not persistent
		if !dbConn.persistent {
			defer dbConn.db.Close()
		}
	}

	// Ping to verify connection is successful and calculate connection time
	err = dbConn.db.PingContext(ctx)

	// Calculate elapsed time
	elapsedTime := time.Since(startTime)

	// Determine success or failure
	success := err == nil
	status := "success"
	if !success {
		status = "failure"
		log.Printf("Connection failed: %v", err)
		
		// If persistent connection failed, reset it
		if dbConn.persistent && dbConn.db != nil {
			dbConn.db.Close()
			dbConn.db = nil
		}
	}

	// Record connection metrics
	tags := makeTagsWithStatus(customTags, status)

	// Record connection latency as distribution
	if err := client.Distribution(connectionLatencyMetric, elapsedTime.Seconds(), tags, 1); err != nil {
		log.Printf("Failed to emit latency metric: %v", err)
	}

	// Record attempt count with final status
	if err := client.Incr(attemptCountMetric, tags, 1); err != nil {
		log.Printf("Failed to emit attempt metric: %v", err)
	}

	// If connection was successful, run a test query and measure its latency
	var queryLatency time.Duration
	if success {
		queryStart := time.Now()
		
		// Execute the custom query
		rows, err := dbConn.db.QueryContext(ctx, dbConn.query)
		if err == nil {
			rows.Close()
		}
		
		queryLatency = time.Since(queryStart)
		
		if err != nil {
			log.Printf("Test query failed: %v", err)
			// Query failed, but connection was successful
			queryTags := makeTagsWithStatus(customTags, "query_failure")
			
			// Record query latency even on failure
			if err := client.Distribution(queryLatencyMetric, queryLatency.Seconds(), queryTags, 1); err != nil {
				log.Printf("Failed to emit query latency metric: %v", err)
			}
		} else {
			// Query successful
			queryTags := makeTagsWithStatus(customTags, "success")
			
			// Record query latency
			if err := client.Distribution(queryLatencyMetric, queryLatency.Seconds(), queryTags, 1); err != nil {
				log.Printf("Failed to emit query latency metric: %v", err)
			}
		}
	}

	return success, elapsedTime, queryLatency
}

func runConnectionTest(dbConn *DatabaseConnection, uri string, timeoutSeconds int, client *statsd.Client, customTags []string) (bool, time.Duration) {
	success, latency, queryLatency := testConnection(dbConn, uri, timeoutSeconds, client, customTags)

	if success {
		if queryLatency > 0 {
			fmt.Printf("Connection test completed successfully (connection: %.3fms, query: %.3fms)\n", 
				float64(latency.Microseconds())/1000, float64(queryLatency.Microseconds())/1000)
		} else {
			fmt.Printf("Connection test completed successfully (connection: %.3fms)\n", float64(latency.Microseconds())/1000)
		}
	} else {
		fmt.Printf("Connection test failed (latency: %.3fms)\n", float64(latency.Microseconds())/1000)
	}

	return success, latency
}

// parseTags parses a string in the format "k1:v1,k2:v2" into a slice of "k1:v1", "k2:v2"
func parseTags(tagsStr string) []string {
	if tagsStr == "" {
		return nil
	}
	
	var result []string
	tagPairs := strings.Split(tagsStr, ",")
	
	for _, pair := range tagPairs {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		
		// Only add pairs that have the format k:v
		if strings.Contains(pair, ":") {
			result = append(result, pair)
		}
	}
	
	return result
}

// makeTagsWithStatus creates a copy of tags and adds/replaces the status tag
func makeTagsWithStatus(customTags []string, status string) []string {
	tags := make([]string, len(customTags))
	copy(tags, customTags)
	
	// Add or replace status tag
	statusAdded := false
	for i, tag := range tags {
		if strings.HasPrefix(tag, "status:") {
			tags[i] = fmt.Sprintf("status:%s", status)
			statusAdded = true
			break
		}
	}
	
	if !statusAdded {
		tags = append(tags, fmt.Sprintf("status:%s", status))
	}
	
	return tags
}
