package api

import (
	"context"
	"database/sql"
	"fmt"
	"jenoptik-backend-interview/internal/middleware"
	"jenoptik-backend-interview/internal/ws"
	"log"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/joho/godotenv"
	_ "modernc.org/sqlite" // Pure Go SQLite driver (No CGO required)
)

type Api struct {
	Engine *gin.Engine
	DB     *sql.DB
	srv    *http.Server
}

func (a *Api) Init(version string) (*gin.Engine, error) {
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(gin.Logger())

	if os.Getenv("AppMode") == "release" {
		gin.SetMode(gin.ReleaseMode)
		slog.Info("Running on release mode")
	} else {
		slog.Info("Running on debug mode")
		if err := godotenv.Load("app.env"); err != nil {
			return nil, err
		}
	}

	// start the events manager
	go ws.Manager.Start()
	// start generating data
	go a.GenerateAndInsertData(ws.Manager.EventsChannel)

	a.Engine = r

	// Health checks
	r.GET("/", func(c *gin.Context) {
		c.JSON(200, gin.H{
			"status": "healthy",
		})
	})
	r.HEAD("/", func(c *gin.Context) {
		c.JSON(200, gin.H{
			"status": "healthy",
		})
	})

	r.Use(a.WithMiddlewares()...)
	a.AddRoutes()
	a.WithServer()
	a.MakeMigrationsSQLite()

	return r, nil
}

func (a *Api) WithMiddlewares() []gin.HandlerFunc {
	valStr := os.Getenv("USE_AUTH_MIDDLEWARE")
	if val, err := strconv.ParseBool(valStr); err == nil && val {
		return []gin.HandlerFunc{
			middleware.CORSMiddleware(),
			middleware.AuthMiddleware(),
		}
	}
	return []gin.HandlerFunc{
		middleware.CORSMiddleware(),
	}
}

func (a *Api) WithServer() {
	port := os.Getenv("APP_PORT")
	if port == "" {
		port = "8080"
	}
	a.srv = &http.Server{
		Addr:         fmt.Sprintf(":%s", port),
		Handler:      a.Engine,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
	}
}

func (a *Api) Start(r *gin.Engine) {
	go func() {
		if err := a.srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Panicf("listen: %s\n", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("Shutdown Server ...")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := a.srv.Shutdown(ctx); err != nil {
		log.Panicln("Server Shutdown: ...", err)
	}

	<-ctx.Done()
	log.Println("Server exiting ...")
}

func (a *Api) MakeMigrationsSQLite() {
	query := `
	CREATE TABLE IF NOT EXISTS sensor_data (
		timestamp TEXT NOT NULL,
		sensor_id TEXT NOT NULL,
		machine_id TEXT NOT NULL,
		name TEXT NOT NULL,
		topic TEXT NOT NULL,
		value TEXT NOT NULL,
		attributes TEXT NOT NULL
	);
	CREATE INDEX IF NOT EXISTS idx_sensor_data_topic_time ON sensor_data (topic, timestamp DESC);
	`

	if _, err := a.DB.Exec(query); err != nil {
		log.Fatalf("Migration failed: %v", err)
	}
	slog.Info("SQLite (Pure Go) migrations completed")
}

// func (a *Api) BatchWriteToDBV(ctx context.Context, data []ws.SensorEvent) error {
// 	if len(data) == 0 {
// 		return nil
// 	}

// 	tx, err := a.DB.BeginTx(ctx, nil)
// 	if err != nil {
// 		return fmt.Errorf("begin tx: %w", err)
// 	}

// 	stmt, err := tx.PrepareContext(ctx, `
// 		INSERT INTO sensor_data (name, timestamp, sensor_id, topic, value, attributes, machine_id)
// 		VALUES (?, ?, ?, ?, ?, ?, ?)
// 	`)
// 	if err != nil {
// 		tx.Rollback()
// 		return fmt.Errorf("prepare stmt: %w", err)
// 	}
// 	defer stmt.Close()

// 	for _, sensor := range data {
// 		if _, err := stmt.ExecContext(ctx,
// 			sensor.Name, sensor.Timestamp, sensor.SensorID,
// 			sensor.Topic, sensor.Value, sensor.Attributes, sensor.MachineID,
// 		); err != nil {
// 			tx.Rollback()
// 			return fmt.Errorf("exec insert: %w", err)
// 		}
// 	}

// 	return tx.Commit()
// }

func (a *Api) BatchWriteToDBV(ctx context.Context, data []ws.SensorEvent) (err error) {
	if len(data) == 0 {
		return nil
	}

	// SQLite standard library transaction
	tx, err := a.DB.BeginTx(ctx, nil)
	if err != nil {
		log.Printf("ERROR: Failed to begin SQLite transaction: %v", err)
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	// Ensure rollback occurs if an error or panic happens
	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
			panic(r)
		} else if err != nil {
			tx.Rollback()
		}
	}()

	// 1. Prepare the statement.
	// This is faster than raw Exec because SQLite only parses the SQL once.
	stmt, err := tx.PrepareContext(ctx, `
        INSERT INTO sensor_data (
            name, 
            timestamp, 
            sensor_id, 
            topic, 
            value, 
            attributes, 
            machine_id
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
    `)
	if err != nil {
		return fmt.Errorf("failed to prepare statement: %w", err)
	}
	defer stmt.Close()

	// 2. Iterate and execute
	for _, sensor := range data {
		// We ensure the timestamp is a string in the format: YYYY-MM-DD HH:MM:SS
		// This is critical for SQLite's date functions to work later.
		ts := sensor.Timestamp
		if t, ok := any(sensor.Timestamp).(time.Time); ok {
			ts = t.Format("2006-01-02 15:04:05")
		}

		_, err = stmt.ExecContext(ctx,
			sensor.Name,
			ts,
			sensor.SensorID,
			sensor.Topic,
			sensor.Value,
			sensor.Attributes,
			sensor.MachineID,
		)
		if err != nil {
			return fmt.Errorf("failed to execute insert: %w", err)
		}
	}

	// 3. Commit the transaction
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	log.Printf("INFO: Successfully batch inserted %d sensor readings into SQLite.", len(data))
	return nil
}

func (a *Api) AddRoutes() {
	EventsRoute(a.Engine, a.DB)
}

func (a *Api) GenerateAndInsertData(eventsChannel chan ws.PGEvent) {
	machineSensorMap := map[string][]string{
		"factory-unit-01": {"factory-unit-01-temperature-sensor-a1", "factory-unit-01-pressure-sensor-a2", "factory-unit-01-flow-sensor-a3"},
		"factory-unit-02": {"factory-unit-02-vibration-sensor-b1", "factory-unit-02-acoustic-sensor-b2"},
		"factory-unit-03": {"factory-unit-03-power-sensor-c1", "factory-unit-03-humidity-sensor-c2", "factory-unit-03-light-sensor-c3", "factory-unit-03-gas-sensor-c4"},
	}

	eventsTicker := time.NewTicker(5 * time.Second)
	defer eventsTicker.Stop()

	const SQLiteTimeFormat = "2006-01-02 15:04:05"

	for range eventsTicker.C {
		data := []ws.SensorEvent{}
		for machineID, sensorList := range machineSensorMap {
			for index, sensor := range sensorList {
				baseValue := 50.0 + float64(index)*2
				metricValue := baseValue + rand.Float64()*5 - 2.5
				valueStr := fmt.Sprintf("%.2f", metricValue)

				currentTimeStr := time.Now().UTC().Format(SQLiteTimeFormat)

				attributes := "{}"
				event := ws.SensorEvent{
					Name:       sensor,
					Timestamp:  currentTimeStr,
					Topic:      sensor,
					Value:      valueStr,
					SensorID:   sensor,
					Attributes: attributes,
					MachineID:  machineID,
				}

				eventsChannel <- ws.PGEvent{
					Timestamp: currentTimeStr,
					TableName: "sensor_data",
					Event:     event,
				}

				data = append(data, event)
			}
		}
		if err := a.BatchWriteToDBV(context.Background(), data); err != nil {
			slog.Error("Failed to batch write", "error", err)
		}
	}
}

func New(apiVersion string, db *sql.DB) Api {
	api := Api{DB: db}
	r, err := api.Init(apiVersion)
	if err != nil {
		panic(err)
	}
	api.Engine = r
	return api
}
