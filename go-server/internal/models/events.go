package models

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

type Event struct {
	Timestamp  time.Time `json:"timestamp"`
	Topic      string    `json:"topic"`
	Value      string    `json:"value"`
	Attributes string    `json:"attributes"`
	MachineID  *string   `json:"machine_id,omitempty"`
	SensorID   *string   `json:"sensor_id,omitempty"`
	Name       *string   `json:"name,omitempty"`
}

type QueryParams struct {
	Timezone      string
	Start         *string
	Stop          *string
	Topics        []string
	Offset        *int64
	MaxRows       *int
	Ctx           context.Context
	DetailedQuery bool
}

// func TimeParse(t *string) (time.Time, error) {
// 	if t == nil {
// 		return time.Time{}, errors.New("timestamp string is nil")
// 	}
// 	return time.Parse(time.RFC3339Nano, *t)
// }

// func (es *Event) Query(tx *sql.Tx, query QueryParams) (map[string][]Event, error) {
// 	groupedResults := make(map[string][]Event)

// 	if len(query.Topics) == 0 {
// 		return nil, errors.New("no topics provided for the query")
// 	}

// 	startTime, err := time.Parse(time.RFC3339, *query.Start)
// 	if err != nil {
// 		return nil, fmt.Errorf("error parsing start time: %w", err)
// 	}
// 	stopTime, err := time.Parse(time.RFC3339, *query.Stop)
// 	if err != nil {
// 		stopTime = time.Now().UTC()
// 	}

// 	startParam := startTime.Format("2006-01-02 15:04:05")
// 	stopParam := stopTime.Format("2006-01-02 15:04:05")

// 	queryDuration := stopTime.Sub(startTime)
// 	intervalSeconds := CalculateSamplingIntervalSeconds(queryDuration)

// 	placeholders := make([]string, len(query.Topics))
// 	args := make([]any, 0, len(query.Topics)+3)
// 	for i := range query.Topics {
// 		placeholders[i] = "?"
// 		args = append(args, query.Topics[i])
// 	}

// 	args = append(args, startParam, stopParam)
// 	queryString := fmt.Sprintf(`
// 		SELECT
// 			COALESCE(datetime((strftime('%%s', timestamp) / %d) * %d, 'unixepoch'), timestamp) AS bucket_time,
// 			value,
// 			topic,
// 			attributes
// 		FROM sensor_data
// 		WHERE topic IN (%s)
// 		AND timestamp >= ?
// 		AND timestamp < ?
// 		GROUP BY bucket_time, topic, value -- Added value to avoid collapsing different readings
// 		ORDER BY bucket_time ASC;
// 	`, intervalSeconds, intervalSeconds, strings.Join(placeholders, ","))

// 	rows, err := tx.QueryContext(query.Ctx, queryString, args...)
// 	if err != nil {
// 		return nil, fmt.Errorf("error executing query: %w", err)
// 	}
// 	defer rows.Close()

// 	for rows.Next() {
// 		var event Event
// 		var timeStr string

// 		if err = rows.Scan(&timeStr, &event.Value, &event.Topic, &event.Attributes); err != nil {
// 			log.Printf("Error scanning row: %v", err)
// 			continue
// 		}

// 		parsedTime, err := time.Parse("2006-01-02 15:04:05", timeStr)
// 		if err != nil {
// 			parsedTime, _ = time.Parse(time.RFC3339, timeStr)
// 		}
// 		event.Timestamp = parsedTime
// 		groupedResults[event.Topic] = append(groupedResults[event.Topic], event)
// 	}

// 	return groupedResults, nil
// }

const SQLiteTimeFormat = "2006-01-02 15:04:05"

func TimeParse(t *string) (time.Time, error) {
	if t == nil {
		return time.Time{}, errors.New("timestamp string is nil")
	}
	// Handles incoming RFC3339 from the API (e.g., 2026-01-13T09:15:00Z)
	return time.Parse(time.RFC3339, *t)
}

// FormatForSQLite ensures the time object matches the DB string format
func FormatForSQLite(t time.Time) string {
	return t.Format(SQLiteTimeFormat)
}

func (es *Event) Query(tx *sql.Tx, query QueryParams) (map[string][]Event, error) {
	groupedResults := make(map[string][]Event)

	if len(query.Topics) == 0 {
		return nil, errors.New("no topics provided")
	}

	startTime, err := TimeParse(query.Start)
	if err != nil {
		return nil, fmt.Errorf("start time error: %w", err)
	}
	stopTime, err := TimeParse(query.Stop)
	if err != nil {
		stopTime = time.Now().UTC()
	}

	intervalSeconds := CalculateSamplingIntervalSeconds(stopTime.Sub(startTime))

	placeholders := make([]string, len(query.Topics))
	args := make([]any, 0, len(query.Topics)+2)
	for i, topic := range query.Topics {
		placeholders[i] = "?"
		args = append(args, topic)
	}

	// CRITICAL: Format parameters as strings to match the column format in DB
	args = append(args, FormatForSQLite(startTime), FormatForSQLite(stopTime))

	// Using GROUP BY on the bucketed time AND the original timestamp/value
	// prevents the 'single item' collapse while still allowing time-sorting.
	queryString := fmt.Sprintf(`
		SELECT 
			datetime((strftime('%%s', timestamp) / %d) * %d, 'unixepoch') AS bucket_time,
			value,
			topic,
			attributes
		FROM sensor_data
		WHERE topic IN (%s)
		AND timestamp >= ?
		AND timestamp < ?
		ORDER BY timestamp ASC;
	`, intervalSeconds, intervalSeconds, strings.Join(placeholders, ","))

	rows, err := tx.QueryContext(query.Ctx, queryString, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var event Event
		var timeStr string

		if err = rows.Scan(&timeStr, &event.Value, &event.Topic, &event.Attributes); err != nil {
			continue
		}

		// Re-parse the DB string back into the struct's time.Time field
		event.Timestamp, _ = time.Parse(SQLiteTimeFormat, timeStr)
		groupedResults[event.Topic] = append(groupedResults[event.Topic], event)
	}

	return groupedResults, nil
}

func (es *Event) SingleValueQuery(tx *sql.Tx, query QueryParams) (map[string][]Event, error) {
	groupedResults := make(map[string][]Event)

	if len(query.Topics) == 0 {
		return nil, errors.New("no topics provided for single value query")
	}

	topic := query.Topics[0]

	queryString := `
		SELECT timestamp, topic, value, attributes
		FROM sensor_data
		WHERE topic = ?
		ORDER BY timestamp DESC
		LIMIT 1;
	`
	rows, err := tx.QueryContext(query.Ctx, queryString, topic)
	if err != nil {
		return nil, fmt.Errorf("error executing single value query for topic %s: %w", topic, err)
	}
	defer rows.Close()

	if rows.Next() {
		var event Event
		if err = rows.Scan(&event.Timestamp, &event.Topic, &event.Value, &event.Attributes); err != nil {
			return nil, err
		}
		groupedResults[event.Topic] = []Event{event}
	}

	return groupedResults, nil
}

func CalculateSamplingIntervalSeconds(queryDuration time.Duration) int64 {
	const maxSamples = 5000
	interval := queryDuration / maxSamples

	seconds := int64(interval.Seconds())
	if seconds < 1 {
		return 1
	}
	return seconds
}
