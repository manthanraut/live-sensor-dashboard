import React, { useState, useEffect, useCallback, useMemo, useRef } from "react";
import { AlertTriangle, Wifi, XCircle, Loader2 } from "lucide-react";
import {
  LineChart,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ResponsiveContainer,
} from "recharts";

interface TelemetryRecord {
  topic: string;
  timestamp: string;
  value: number;
}

interface ChartPlaceholderProps {
  data: TelemetryRecord[];
}

const API_BASE_URL = "http://localhost:8080";
const WS_URL = "ws://localhost:8080/events/ws";

// Hardcoded map for machine-sensor relationships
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

// Real-time Chart Component
const RealtimeChart: React.FC<ChartPlaceholderProps> = ({ data }) => {
  if (data.length === 0) {
    return (
      <div className="flex items-center justify-center h-full text-gray-500">
        No live data yet. Select a device and sensor to start streaming.
      </div>
    );
  }

  const latestValue = data[data.length - 1]?.value;

  return (
    <div className="h-full flex flex-col">
      <div className="flex justify-between items-center mb-4">
        <div className="flex items-center space-x-2">
          <div className="w-3 h-3 bg-green-500 rounded-full animate-pulse"></div>
          <h3 className="text-lg font-bold text-green-700">Live Stream</h3>
        </div>
        <div className="text-sm">
          <span className="text-gray-600">Latest: </span>
          <span className="text-green-600 font-bold text-xl">
            {Number(latestValue).toFixed(2)}
          </span>
        </div>
      </div>

      <ResponsiveContainer width="100%" height="100%">
        <LineChart data={data}>
          <CartesianGrid strokeDasharray="3 3" />
          <XAxis dataKey="timestamp" hide />
          <YAxis />
          <Tooltip />
          <Line
            type="monotone"
            dataKey="value"
            stroke="#16a34a"
            strokeWidth={2}
            dot={false}
          />
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
};

const initialDeviceId = "factory-unit-01";
const initialSensorId = MACHINE_SENSOR_MAP[initialDeviceId][0];

export function Welcome() {
  const [deviceId, setDeviceId] = useState<string>(initialDeviceId);
  const [sensorId, setSensorId] = useState<string>(initialSensorId);
  const [historicalData, setHistoricalData] = useState<TelemetryRecord[]>([]);
  const [realtimeStream, setRealtimeStream] = useState<TelemetryRecord[]>([]);
  const [isLoadingHistory, setIsLoadingHistory] = useState<boolean>(false);
  const [wsStatus, setWsStatus] = useState<string>("Disconnected");
  const [error, setError] = useState<string | null>(null);
  const wsRef = useRef<WebSocket | null>(null);
  const reconnectTimeoutRef = useRef<NodeJS.Timeout | null>(null);
  const retryCountRef = useRef<number>(0);

  useEffect(() => {
    const sensorsForDevice = MACHINE_SENSOR_MAP[deviceId] || [];
    if (!sensorsForDevice.includes(sensorId) && sensorsForDevice.length > 0) {
      setSensorId(sensorsForDevice[0]);
    }
    setRealtimeStream([]);
  }, [deviceId]);

  const connectWebSocket = useCallback(() => {
    if (!deviceId || !sensorId) {
      setWsStatus("Awaiting Selection");
      return;
    }

    if (wsRef.current) {
      wsRef.current.close();
    }

    const ws = new WebSocket(
      `${WS_URL}?userid=someexampleuserid&device_1=${deviceId}&access_token=mytoken123`
    );
    wsRef.current = ws;
    setWsStatus("Connecting...");

    ws.onopen = () => {
      setWsStatus("Connected");
      setError(null);
      retryCountRef.current = 0;

      if (reconnectTimeoutRef.current) {
        clearTimeout(reconnectTimeoutRef.current);
        reconnectTimeoutRef.current = null;
      }

    };

    ws.onmessage = (event: MessageEvent) => {
      try {
        const data: TelemetryRecord = JSON.parse(event.data);
        setRealtimeStream((prevStream: TelemetryRecord[]) => {
          const newStream = [...prevStream, data].slice(-50);
          return newStream;
        });
      } catch (e) {
        console.error("Error parsing WebSocket message:", e);
      }
    };

    ws.onclose = () => {

      // Exponential backoff logic
      const delay = Math.min(1000 * Math.pow(2, retryCountRef.current), 30000);
      const delayInSeconds = (delay / 1000).toFixed(0);

      setWsStatus("Connecting...");
      setError(`Connection failed. Trying again in ${delayInSeconds} seconds...`);

      retryCountRef.current += 1;

      reconnectTimeoutRef.current = setTimeout(() => {
        connectWebSocket();
      }, delay);
    };

    ws.onerror = (e) => {
      setWsStatus("Error");
      setError("Connection error. Please check your network and try again.");
      console.error("WebSocket Error:", e);
    };
  }, [deviceId, sensorId]);

  useEffect(() => {
    connectWebSocket();

    return () => {
      if (reconnectTimeoutRef.current) {
        clearTimeout(reconnectTimeoutRef.current);
      }
      if (wsRef.current) {
        wsRef.current.close();
      }
    };
  }, [deviceId, connectWebSocket]);

  const getPastTime = () => {
    const time = new Date();
    time.setHours(time.getHours() - 2);
    return time.toISOString();
  };

  const fetchHistoricalData = useCallback(async (sensorId: string) => {
    if (!sensorId) return;
    setIsLoadingHistory(true);
    setError(null);
    setHistoricalData([]);

    const startTime = getPastTime();
    const endTime = new Date().toISOString();
    try {
      const response = await fetch(
        `${API_BASE_URL}/events/get?userid=someuser&topic_1=${sensorId}&start=${startTime}&stop=${endTime}`,
        {
          method: "GET",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer mytoken123",
          },
        }
      );

      if (response.status === 401) {
        throw new Error("Access denied. Please check your credentials.");
      }
      if (!response.ok) {
        throw new Error(
          `Unable to load past records. Please try again later.`
        );
      }

      const result = await response.json();

      const seriesMap = result.data?.series;

      if (seriesMap && typeof seriesMap === "object") {
        const eventsForSensor: any[] = seriesMap[sensorId] || [];
        const records: TelemetryRecord[] = eventsForSensor.map(
          (event: TelemetryRecord) => ({
            topic: event.topic || sensorId,
            timestamp: event.timestamp,
            value: event.value,
          })
        );

        setHistoricalData(records);
      } else {
        console.warn(
          "API returned unexpected data structure (expected map under data.series):",
          result
        );
        setHistoricalData([]);

        if (result.data && Object.keys(result.data).length > 0) {
          setError(
            "Unable to display data. The format received is unexpected."
          );
        }
      }
    } catch (e) {
      const errorMessage = e instanceof Error ? e.message : "Something went wrong";
      setError(errorMessage);
    } finally {
      setIsLoadingHistory(false);
    }
  }, []);

  useEffect(() => {
    fetchHistoricalData(sensorId);
  }, [sensorId, fetchHistoricalData]);

  const filteredRealtimeData: TelemetryRecord[] = useMemo(() => {
    return realtimeStream.filter(
      (d) => d.topic === sensorId
    );
  }, [realtimeStream, sensorId]);

  const getWsStatusClass = (status: string) => {
    switch (status) {
      case "Connected":
        return "bg-green-500";
      case "Connecting...":
        return "bg-yellow-500";
      case "Disconnected":
        return "bg-red-500";
      case "Error":
        return "bg-red-700";
      case "Awaiting Selection":
        return "bg-blue-500";
      default:
        return "bg-gray-500";
    }
  };

  const currentSensors = MACHINE_SENSOR_MAP[deviceId] || [];

  const formatTimestamp = (isoString: string) => {
    if (!isoString) return "N/A";

    const date = new Date(isoString);

    // Check if date is valid
    if (isNaN(date.getTime())) return isoString;

    return new Intl.DateTimeFormat("en-US", {
      month: "short",
      day: "numeric",
      year: "numeric",
      hour: "2-digit",
      minute: "2-digit",
      hour12: true,
    }).format(date);
  };

  return (
    <div className="min-h-screen bg-gray-50 p-4 sm:p-8 font-sans">
      <div className="mx-auto">
        <header className="mb-8 bg-white p-6 rounded-xl shadow-lg border-t-4 border-indigo-600">
          <h1 className="text-3xl font-extrabold text-indigo-800 mb-2">
            IoT Telemetry Dashboard
          </h1>
          <p className="text-gray-600">
            Real-time and historical data visualization for industrial devices.
          </p>
          <div className="mt-4 flex flex-wrap items-center gap-6 text-sm">
            <div className="flex items-center space-x-1">
              <span className="font-medium text-gray-700">
                <Wifi className="h-4 w-4 inline mr-1 text-indigo-600" />
                WS Status:
              </span>
              <span
                className={`px-3 py-1 rounded-full font-semibold text-white ${getWsStatusClass(wsStatus)} transition duration-300`}
              >
                {wsStatus}
              </span>
            </div>

            <div className="flex items-center space-x-2">
              <span className="font-medium text-gray-700">Machine ID:</span>
              <select
                value={deviceId}
                onChange={(e) => setDeviceId(e.target.value)}
                className="px-3 py-2 border border-gray-300 rounded-lg shadow-sm focus:ring-indigo-500 focus:border-indigo-500 transition duration-150 text-gray-900 bg-white"
              >
                {Object.keys(MACHINE_SENSOR_MAP).map((id) => (
                  <option key={id} value={id}>
                    {id
                      .toUpperCase()
                      .replace("-", " ")
                      .replace("UNIT", " Unit ")}
                  </option>
                ))}
              </select>
            </div>

            {/* Sensor Selector */}
            <div className="flex items-center space-x-2">
              <span className="font-medium text-gray-700">Sensor ID:</span>
              <select
                value={sensorId}
                onChange={(e) => setSensorId(e.target.value)}
                className="px-3 py-2 border border-gray-300 rounded-lg shadow-sm focus:ring-indigo-500 focus:border-indigo-500 transition duration-150 w-64 text-gray-900 bg-white"
                disabled={currentSensors.length === 0}
              >
                {currentSensors.length > 0 ? (
                  currentSensors.map((id) => (
                    <option key={id} value={id}>
                      {id}
                    </option>
                  ))
                ) : (
                  <option value="" disabled>
                    No sensors found
                  </option>
                )}
              </select>
            </div>
          </div>
          {error && (
            <div className="mt-4 p-3 bg-red-100 border border-red-400 text-red-700 rounded-lg flex items-center space-x-2">
              <AlertTriangle className="h-5 w-5 flex-shrink-0" />
              <p className="font-medium">{error}</p>
            </div>
          )}
        </header>

        <div className="grid grid-cols-1 lg:grid-cols-3 gap-8">
          <section className="lg:col-span-2 h-[50vh] p-6 bg-white rounded-xl shadow-lg">
            <RealtimeChart data={filteredRealtimeData} />
          </section>

          <section className="lg:col-span-1 h-[50vh] p-6 bg-white rounded-xl shadow-lg overflow-y-auto">
            <h2 className="text-lg font-bold text-blue-700 mb-4 border-b pb-2">
              Past Records
            </h2>
            {isLoadingHistory ? (
              <div className="text-center py-8 flex items-center justify-center space-x-2 text-blue-600">
                <Loader2 className="animate-spin h-5 w-5" />
                <span>Loading past records...</span>
              </div>
            ) : (
              <ul className="space-y-3">
                {Array.isArray(historicalData) && historicalData.length > 0 ? (
                  historicalData.slice(0, 10).map((record, index) => {
                    return (
                      <li
                        key={index}
                        className="p-3 bg-gray-50 rounded-lg hover:bg-gray-100 transition duration-100 border-l-4 border-blue-400"
                      >
                        <div className="flex justify-between items-start">
                          <div className="flex flex-col">
                            <p className="text-sm font-semibold text-gray-800">
                              {formatTimestamp(record.timestamp)}
                            </p>
                            <p className="text-[10px] uppercase tracking-wider text-gray-400 font-bold">
                              {record.topic}
                            </p>
                          </div>
                          <p className="text-xl font-mono text-blue-600 font-extrabold">
                            {record.value}
                          </p>
                        </div>
                      </li>
                    );
                  })
                ) : (
                  <li className="text-center py-4 text-sm text-gray-500">
                    <XCircle className="h-5 w-5 inline text-gray-400 mb-2" />
                    <p>No past records found for the selected sensor.</p>
                  </li>
                )}
              </ul>
            )}
          </section>
        </div>
      </div>
    </div>
  );
}
