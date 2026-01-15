# Frontend coding challenge

Hello and thanks for attempting our coding challenge. This challenge focuses on some of the fundamental aspects of the role you are hoping to fill. It comprises of basic operations like

- api call
- basic auth
- data streaming
- UI development best practices

## Required tools

Below are a list of softwares required to be pre-installed before challenge can be successfully completed.

- golang
- nodejs

## Setup structure

The initial thing to do is to download the golang binary [here](https://go.dev/doc/install) for your operating system.
After installing the executable, you can simply run the following to verify the installation

```json
   go version
```

- There is a `go-server` folder. You do not need to change anything here!
  You would simply need to open to terminals. On one of the terminals, change directory into the `go-server` folder and run the following commands

```bash
$ go mod tidy
$ go run cmd/main.go
```

On another terminal, switch to the `react-ui` folder. This is where you would perform all your developments.
Do not change the `port` for the react app. If you must, you have to update the value inside `go-server/app.env`.

# Tasks that need to be completed

There are already some base code upon which you are expected to improve. The following tasks can be completed in any sequence of your choice.

## Task 1.

A basic websocket connection is already implemented. Implement a more robust websocket connection/reconnection logic that gracefully retries reconnection on failure with exponential backoff or any other retry mechanism of your choice. Also improve the error handler.

## Taks 2.

On the home page, improve on the logic already to correctly visualize the timeseries chart (using any chart library of your choice) as well as the list view to the side.
The data returned from the server is of type

```json
{
  "data": {
    "series": {
      "factory-unit-01-pressure-sensor-a2": [
        {
          "timestamp": "2025-12-02T11:01:40Z",
          "topic": "factory-unit-01-pressure-sensor-a2",
          "value": "54.46",
          "attributes": "{}"
        },
        {
          "timestamp": "2025-12-02T11:01:45Z",
          "topic": "factory-unit-01-pressure-sensor-a2",
          "value": "53.86",
          "attributes": "{}"
        }
      ]
    }
  },
  "success": true
}
```

The deviceIDs and their corresponding sensorIDs are also hardcoded, and are

```json
const MACHINE_SENSOR_MAP: Record<string, string[]> = {
  "factory-unit-01": [
    "factory-unit-01-temperature-sensor-a1",
    "factory-unit-01-pressure-sensor-a2",
    "factory-unit-01-flow-sensor-a3",
  ],
  "factory-unit-02": [
    "factory-unit-02-vibration-sensor-b1",
    "factory-unit-02-acoustic-sensor-b2",
  ],
  "factory-unit-03": [
    "factory-unit-03-power-sensor-c1",
    "factory-unit-03-humidity-sensor-c2",
    "factory-unit-03-light-sensor-c3",
    "factory-unit-03-gas-sensor-c4",
  ],
};
```

## Task 3: UI/UX Refinements

- Data Display: Ensure historical data is clearly separated from real-time data on the chart. Consider color-coding or using distinct chart components.

- Loading States: Verify that all loading states (isLoadingHistory) and error messages are clearly presented to the user.

## Task 4: Basic Auth

In the `go-server/app.env`, there is an environment variable `USE_AUTH_MIDDLEWARE`, toggle it to `true` and restart the backend app using `go run cmd/main.go`.
What do you notice? What possible ways could you solve the issue.

Note: For authentication, the backend expects a `access_token` as a cookie, a `Bearer` token or a `access_token` as a query parameter. The actual value of the token does not matter.

### Happy coding!

Final Output
<img width="1508" height="705" alt="Screenshot 2026-01-15 at 6 08 34 PM" src="https://github.com/user-attachments/assets/3bcbd9ef-68e6-46ad-8a33-4eddbbb4aa96" />

