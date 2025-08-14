# BLE Gateway System

A Bluetooth Low Energy (BLE) gateway for collecting and processing data from multiple sensor devices, designed to run on Linux-based single-board computers (e.g., Orange Pi Zero 2W).

## Features

- **Multi-device support**: Connect to and manage multiple BLE sensor devices simultaneously
- **Data collection**: Receive and process sensor data including:
  - IMU (accelerometer, gyroscope)
  - Proximity
  - Barometric pressure
- **Data storage**:
  - Raw JSONL files with timestamps
  - Aggregated JSON exports
  - Automatic file rotation
- **Device management**:
  - Automatic discovery and connection
  - RSSI-based filtering
  - Connection monitoring and recovery
- **Modular architecture**: Easily extendable for new sensor types

## Requirements

- Python 3.7+
- Linux-based system with Bluetooth support (BlueZ stack)
- Required packages:


## Installation

1. Clone the repository:
 ```bash
 git clone https://github.com/yourusername/ble-gateway.git
 cd ble_manager_receive_from_device.py
  ```
2. Install dependencies:
 ```bash
 pip install -r requirements.txt
  ```

3. Ensure Bluetooth is enabled
 ```bash
sudo hciconfig hci0 up
 ```

## Configuration
Edit the sensor_configs dictionary in the main script to match your devices:
```python
sensor_configs = {
    "Sensor1": {
        "target_name": "Device1",
        "service_uuid": "12345678-1234-5678-1234-56789abcdef0",
        "characteristic_uuids": ["12345678-1234-5678-1234-56789abcdef1"],
        "write_uuid": "12345678-1234-5678-1234-56789abcdef8",
        "rssi_threshold": -80,
        "sensor_types": ['imu', 'proximity', 'barometric']
    }
    # Add more devices as needed
}
```

## Usage
Run the gateway
```bash
python3 ble_manager_receive_from_device.py
```

## Data Outputs
The system creates two output directories:
1. `json_data_output/`: Raw JSONL files with complete sensor readings
  - Format: `sensor_data_[device_id]_[timestamp]_[mac].jsonl`
  - Contains full history with timestamps
2. `aggregated_data_output/`: Periodic aggregated JSON exports
  - Format: `aggregated_sensor_data_[timestamp].json`
  - Contains the latest readings from all devices

## System Architecture
```mermaid
graph TD
    A[BLE Manager] -->|manages| B[Sensor Device 1]
    A -->|manages| C[Sensor Device 2]
    A -->|manages| D[Sensor Device N]
    B -->|stores data| E[Local JSONL files]
    C -->|stores data| E
    D -->|stores data| E
    A -->|exports| F[Aggregated JSON]
```
