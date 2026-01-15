package main

import (
	"context"
	"database/sql"
	"fmt"
	"jenoptik-backend-interview/internal/api"
	"log"
	"log/slog"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	apiVersion = "v1"
)

func main() {
	// Initialize a structured logger (e.g., Slog)
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	slog.Info("starting server...", slog.Any(
		"success", true,
	), slog.String("api-version", apiVersion))
	PGDB, pgErr := InitSQLiteDatabase()
	if pgErr != nil {
		log.Fatal("could not initialiaze postgres database. error: ", pgErr)
	}

	a := api.New(apiVersion, PGDB)
	a.Start(a.Engine)
}

func InitPGDatabase() (*pgxpool.Pool, error) {
	connStr := os.Getenv("DATABASE_URL")
	if connStr == "" {
		return nil, fmt.Errorf("DATABASE_URL environment variable is not set")
	}

	poolConfig, pErr := pgxpool.ParseConfig(connStr)
	if pErr != nil {
		return nil, fmt.Errorf("failed to parse connection string: %w", pErr)
	}

	poolConfig.MaxConns = 100
	poolConfig.MinConns = 5
	poolConfig.MaxConnIdleTime = 10 * time.Minute
	poolConfig.MaxConnLifetime = time.Hour

	const maxRetries = 10
	var dbPool *pgxpool.Pool
	var err error

	fmt.Printf("Attempting to connect to database using: %s\n", connStr)

	for i := 1; i <= maxRetries; i++ {
		dbPool, err = pgxpool.NewWithConfig(context.Background(), poolConfig)
		if err == nil {
			pingErr := dbPool.Ping(context.Background())
			if pingErr == nil {
				fmt.Println("Successfully connected and pinged the database.")
				return dbPool, nil
			}

			fmt.Printf("Attempt %d: Ping failed. Retrying... Error: %v\n", i, pingErr)
			dbPool.Close()
			err = pingErr
		} else {
			fmt.Printf("Attempt %d: Connection failed. Retrying... Error: %v\n", i, err)
		}

		if i < maxRetries {
			sleepTime := time.Duration(i) * time.Second
			fmt.Printf("Waiting for %v seconds before next attempt.\n", sleepTime.Seconds())
			time.Sleep(sleepTime)
		}
	}

	return nil, fmt.Errorf("failed to initialize database after %d attempts. Last error: %w", maxRetries, err)
}

func InitSQLiteDatabase() (*sql.DB, error) {
	// 1. Get database path from env or use a default local file
	dbPath := os.Getenv("DATABASE_URL")
	if dbPath == "" {
		dbPath = "data.db" // Fallback to local file
	}

	// 2. Add performance pragmas to the connection string
	// _pragma=journal_mode(WAL): Enables Write-Ahead Logging (essential for concurrency)
	// _pragma=busy_timeout(5000): Wait up to 5s if the DB is locked before erroring
	// _pragma=synchronous(NORMAL): Faster writes without sacrificing much safety
	dsn := fmt.Sprintf("%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)", dbPath)

	const maxRetries = 5
	var db *sql.DB
	var err error

	fmt.Printf("Attempting to initialize SQLite at: %s\n", dbPath)

	for i := 1; i <= maxRetries; i++ {
		db, err = sql.Open("sqlite", dsn)
		if err == nil {
			err = db.Ping()
			if err == nil {
				db.SetMaxOpenConns(10)
				db.SetMaxIdleConns(5)
				db.SetConnMaxLifetime(30 * time.Minute)

				fmt.Println("Successfully connected and pinged SQLite.")
				return db, nil
			}
			db.Close()
		}

		fmt.Printf("Attempt %d: Failed to open/ping SQLite. Error: %v\n", i, err)
		if i < maxRetries {
			time.Sleep(time.Duration(i) * time.Second)
		}
	}

	return nil, fmt.Errorf("failed to init SQLite after %d attempts: %w", maxRetries, err)
}
