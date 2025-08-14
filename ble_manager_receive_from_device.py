import asyncio
import struct
import sys
import time
import json
import shutil
import fcntl
import os
from typing import Dict, List, Callable, Optional, Any
from datetime import datetime
from bleak import BleakClient, BleakScanner, BleakError
import logging

"""
BLE Gateway System
------------------

This module implements a Bluetooth Low Energy (BLE) gateway system that runs on a Linux-based SBC (e.g., Orange Pi Zero 2W with AP6256 module).
It uses the Bleak Python library to scan, connect, receive, and process data from multiple BLE-enabled sensor devices.

Data is aggregated, logged, and saved to disk (in .jsonl format), and exported periodically to JSON files for downstream systems.

Key Features:
- Supports multiple sensor devices (IMU, proximity, barometric).
- Real-time BLE data collection and notification handling.
- Periodic file rotation and aggregation export.
- Device connection management and reconnection handling.
- Disk-based storage for raw and aggregated data.
"""

# Logger configuration:
# Set the logging threshold to INFO level, log messages of severity INFO and above(WARNING, ERROR, CRITICAL)
# Defines the log message format
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Global configuration Variables
GATEWAY_LOC = "Orange Pi Gateway"
BLUETOOTH_ADAPTER = "hci0"          # Bluetooth interface （BlueZ stack)
MAX_CONCURRENT_DEVICES = 10         # Increased for multiple devices
LOCK_FILE = "/tmp/bluetooth_lock"   # Path to lock file ensuring only one process accesses the Bluetooth adaptor at a time
SCAN_INTERVAL = 30                  # How often to scan nearby devices
FILE_ROTATION_INTERVAL = 300        # 5 minutes for JSON files
DATA_EXPORT_INTERVAL = 60           # How often to create a new CSV file

class BLEManager:
    """
    BLEManager is responsible for discovering, connecting, and managing multiple BLE devices.
    It handles:
    - Scanning for BLE devices using RSSI/name filters.
    - Connecting to matched devices using BleakClient.
    - Subscribing to BLE notifications via characteristic UUIDs.
    - Aggregating and exporting sensor data.
    - Managing disconnections and clean-up routines.
    
    Attributes:
        sensor_configs: Per-device configuration including UUIDs and thresholds.
        clients: Active BleakClient connections.
        devices: SensorDevice objects per MAC address.
        json_data_storage: Recent historical sensor data per device (in memory).
        aggregated_data: Most recent sensor reading per device (in memory).
        ...
    """

    # Constructor and Variables Initialization
    def __init__(self, sensor_configs: Dict[str, Dict]):    
        self.sensor_configs = sensor_configs                                # Sensor config 
        self.clients: Dict[str, BleakClient] = {}                           # Dictionary mapping device MAC addresses to their BleakClient (manage BLE connection)
        self.devices: Dict[str, 'SensorDevice'] = {}                        # Mapping MAC addresses to SensorDevice
        
        self.json_data_storage: Dict[str, List[Dict[str, Any]]] = {}        # JSON data storage structure: {device_id: [sensor_data_dict, ...]}
        
        self.aggregated_data: Dict[str, Dict[str, Any]] = {}                # Aggregated data for export: {device_id: latest_sensor_readings}
        
        self.address_to_name: Dict[str, str] = {}
        self.address_to_device_id: Dict[str, str] = {}
        self.connected = asyncio.Event()
        self.running = False
        self.last_scan_time = 0
        self.last_export_time = time.time()
        
        # Create data directories
        os.makedirs('json_data_output', exist_ok=True)                      # Stores received raw JSON data
        os.makedirs('aggregated_data_output', exist_ok=True)                # Stores Aggregated Data (for other modules)

    # Function1: Discover Devices
    async def scan_and_connect(self):
        # Stop Scanning When number of connected devices reaches maximum
        if len(self.clients) >= MAX_CONCURRENT_DEVICES:
            logger.info(f"Maximum concurrent devices ({MAX_CONCURRENT_DEVICES}) reached")
            return
        
        logger.info("[BLE] Scanning for devices...")
        
        # Uses the Bluetooth adaptor (hci0)
        # Sets a 10s timeout for scanning operation
        lock = self._acquire_bluetooth_lock()
        try:
            scanner = BleakScanner(adapter=BLUETOOTH_ADAPTER)
            devices = await asyncio.wait_for(scanner.discover(), timeout=10)
            
            for d in devices:
                if not d.name:
                    continue  # Skip unnamed devices
                    
                # Check if the target device is the device in sensor_configs
                sensor_config = None
                for sensor_type, config in self.sensor_configs.items():
                    if d.name == config.get('target_name', sensor_type):
                        sensor_config = config
                        break
                
                if not sensor_config:
                    continue
                
                # Check RSSI (signal strength) again threshold(-80 dBm)
                if d.rssi < sensor_config.get('rssi_threshold', -80):
                    logger.debug(f"Device {d.name} RSSI too weak: {d.rssi}")
                    continue
                
                # Create unique DEVICE ID by combining name and AMC address
                device_id = f"{d.name}_{d.address.replace(':', '')}"
                
                # Skip already connected devices
                if d.address in self.clients:
                    continue
                
                # If all check pass, initiates connection
                await self._connect_device(d, sensor_config, device_id)
                
                # Stop processing more devices if the limit reached
                if len(self.clients) >= MAX_CONCURRENT_DEVICES:
                    break
        
        except asyncio.TimeoutError:
            logger.warning("Scan timeout")
        except Exception as e:
            logger.error(f"Scan error: {e}")
        finally:
            self._release_bluetooth_lock(lock)

    # Function 2: Device Connection
    async def _connect_device(self, device, sensor_config, device_id):
        try:
            client = BleakClient(device.address, adapter=BLUETOOTH_ADAPTER)
            await asyncio.wait_for(client.connect(), timeout=15)
            
            if client.is_connected:
                logger.info(f"[BLE] Connected to {device.name} ({device.address}) RSSI: {device.rssi}")
             
                self.clients[device.address] = client
                self.address_to_name[device.address] = device.name
                self.address_to_device_id[device.address] = device_id
                
                # Initialize JSON data storage for this device
                self.json_data_storage[device_id] = []
                self.aggregated_data[device_id] = {}
                
                # Create SensorDevice instance
                sensor_device = SensorDevice(
                    device=device,
                    client=client,
                    config=sensor_config,
                    device_id=device_id,
                    manager=self
                )
                self.devices[device.address] = sensor_device                # Use MAC address as the index
                
                if await sensor_device.initialize():
                    logger.info(f"[BLE] Device {device_id} initialized successfully")
                else:
                    await self._disconnect_device(device.address)
        
        except Exception as e:
            logger.error(f"[ERROR] Failed to connect to {device.name}: {e}")
            if device.address in self.clients:
                try:
                    await self.clients[device.address].disconnect()
                except:
                    pass
                self._cleanup_device(device.address)                # Clean Up all failed connections

    # Function 3: Disconnect a device
    async def _disconnect_device(self, mac_address: str):
        if mac_address in self.devices:
            await self.devices[mac_address].cleanup()
            del self.devices[mac_address]
        
        if mac_address in self.clients:
            try:
                if self.clients[mac_address].is_connected:
                    await self.clients[mac_address].disconnect()
                    logger.info(f"[BLE] Disconnected {mac_address}")
            except Exception as e:
                logger.error(f"[ERROR] Failed to disconnect {mac_address}: {e}")
        
        self._cleanup_device(mac_address)

    # Function 4: Clean all related data in BLE Manager
    def _cleanup_device(self, mac_address: str):
        device_id = self.address_to_device_id.get(mac_address)
        if device_id:
            self.json_data_storage.pop(device_id, None)
            self.aggregated_data.pop(device_id, None)
        
        self.clients.pop(mac_address, None)
        self.address_to_name.pop(mac_address, None)
        self.address_to_device_id.pop(mac_address, None)

    # Function 5: Store JSON sensor data from a device
    def store_json_data(self, device_id: str, sensor_data: Dict[str, Any]):
        if device_id not in self.json_data_storage:
            self.json_data_storage[device_id] = []
        
        # Creates a new dictionary that add timestamp, gateway location to the data
        timestamped_data = {
            'timestamp': datetime.now().isoformat(),
            'gateway_location': GATEWAY_LOC,
            **sensor_data
        }
        
        # Appends the enhanced data to the device's data list
        self.json_data_storage[device_id].append(timestamped_data)
        
        # Update aggregated data with latest readings
        self.aggregated_data[device_id] = timestamped_data
        
        # Keep only last 1000 entries per device to manage memory
        if len(self.json_data_storage[device_id]) > 1000:
            self.json_data_storage[device_id] = self.json_data_storage[device_id][-1000:]

    # Function 6: Get all stored JSON data （at most 1000 JSON data for each device)
    def get_all_json_data(self) -> Dict[str, List[Dict[str, Any]]]:
        return self.json_data_storage.copy()

    # Function 7: Get latest sensor readings from all devices (one JSON data for each device)
    # Example
    """
    {
    "device_id_1": {timestamp: "2023-01-01T00:05:00", temperature: 27, ...}, 
    "device_id_2": {timestamp: "2023-01-01T00:05:00", humidity: 45, ...}     
    }
    """
    # data = self.ble_manager.get_aggregated_data()
    def get_aggregated_data(self) -> Dict[str, Dict[str, Any]]:
        return self.aggregated_data.copy()

    # Function 8: Clear stored data for a specific device or all devices
    def clear_json_data(self, device_id: str = None):
        if device_id:
            self.json_data_storage[device_id] = []
        else:
            for device in self.json_data_storage:
                self.json_data_storage[device] = []

    # Function 9: Export aggregated data to JSON file for other modules
    async def export_aggregated_data(self):
        if not self.aggregated_data:
            return
        
        try:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"aggregated_sensor_data_{timestamp}.json"
            filepath = os.path.join('aggregated_data_output', filename)
            
            export_data = {
                'gateway_location': GATEWAY_LOC,
                'export_timestamp': datetime.now().isoformat(),
                'device_count': len(self.aggregated_data),
                'devices': self.aggregated_data
            }
            
            with open(filepath, 'w') as f:
                json.dump(export_data, f, indent=2)
            
            logger.info(f"[EXPORT] Aggregated data exported to {filename}")
            
        except Exception as e:
            logger.error(f"[ERROR] Failed to export aggregated data: {e}")
    # Get the data: 
    '''
        import json
        from pathlib import Path

        def read_latest_export():
            export_dir = Path('aggregated_data_output')
            files = sorted(export_dir.glob('aggregated_sensor_data_*.json'), reverse=True)
            
            if not files:
                raise FileNotFoundError("No export files found")

            with open(files[0], 'r') as f:
                return json.load(f)


        data = read_latest_export()
    '''

    # Function 10: Return the status of Devices
    def get_device_status(self) -> Dict[str, Dict]:
        status = {}
        for address, device in self.devices.items():
            device_id = self.address_to_device_id.get(address, address)
            status[device_id] = {
                'address': address,
                'name': self.address_to_name.get(address, 'Unknown'),
                'connected': self.clients[address].is_connected if address in self.clients else False,
                'running': device.running if hasattr(device, 'running') else False,
                'data_points': len(self.json_data_storage.get(device_id, [])),
                'last_update': self.aggregated_data.get(device_id, {}).get('timestamp', 'Never')
            }
        return status

    # Function 11: Disconnect all devices
    async def disconnect_all(self):
        logger.info("[BLE] Disconnecting all devices...")
        for mac_address in list(self.clients.keys()):
            await self._disconnect_device(mac_address)
        
        self.clients.clear()
        self.devices.clear()
        self.address_to_name.clear()
        self.address_to_device_id.clear()
        self.json_data_storage.clear()
        self.aggregated_data.clear()
        self.connected.clear()

    # Function 12: Main Event Loop
    async def run(self):
        logger.info("[BLE] Starting Multi-Sensor BLE Manager")
        self.running = True                                 # Set running flag to enable the main loop
        
        try:
            while self.running:
                # Periodic device scanning (Discovers and connects to BLE devices)
                if time.time() - self.last_scan_time > SCAN_INTERVAL:
                    await self.scan_and_connect()
                    self.last_scan_time = time.time()       # Updates last scan timestamp
                    
                    if self.clients and not self.connected.is_set():
                        self.connected.set()
                        logger.info("[BLE] Devices connected and system active")
                
                # Process device data
                await self._process_devices()
                
                # Export aggregated data periodically
                if time.time() - self.last_export_time > DATA_EXPORT_INTERVAL:
                    await self.export_aggregated_data()
                    self.last_export_time = time.time()
                
                # Status reporting
                await self._print_status()
                
                await asyncio.sleep(0.1)

        except KeyboardInterrupt:
            logger.info("[INFO] Keyboard interrupt received")
        except Exception as e:
            logger.error(f"[ERROR] Unexpected error in run(): {e}")
        finally:
            self.running = False
            await self.disconnect_all()

    # Function 13: Process the data of connected devices and manage disconnected devices
    async def _process_devices(self):
        disconnected_devices = []
        
        for address, device in list(self.devices.items()):
            if address in self.clients and self.clients[address].is_connected:
                device.process_data()       # Call the process_data function of sensor devices
            else:
                logger.warning(f"Device {self.address_to_device_id.get(address)} disconnected")
                disconnected_devices.append(address)
        
        for address in disconnected_devices:
            await self._disconnect_device(address)

    # Function 14: Periodically prints status (every 30s)
    async def _print_status(self):
        if hasattr(self, '_last_status_time'): 
            if time.time() - self._last_status_time < 30:
                return
        
        self._last_status_time = time.time()
        status = self.get_device_status()
        connected_count = sum(1 for s in status.values() if s['connected'])
        total_data_points = sum(s['data_points'] for s in status.values())
        
        logger.info(f"[STATUS] Connected devices: {connected_count}/{len(status)} | Total data points: {total_data_points}")
        
        for device_id, info in status.items():
            logger.info(f"  - {device_id}: {'Connected' if info['connected'] else 'Disconnected'} "
                       f"(Data points: {info['data_points']}, Last: {info['last_update'][:19] if info['last_update'] != 'Never' else 'Never'})")

    # Function15: Obtain a non-blocking exclusive file lock
    def _acquire_bluetooth_lock(self):
        try:
            lock_file = open(LOCK_FILE, "w")
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return lock_file
        except (OSError, IOError):
            return None

    # Function 16: release the lock and close the file
    def _release_bluetooth_lock(self, lock_file):
        if lock_file:
            try:
                fcntl.flock(lock_file, fcntl.LOCK_UN)
                lock_file.close()
            except:
                pass


class SensorDevice:
    
    """
    Represents a single BLE sensor device managed by the gateway system.

    The SensorDevice class handles all communication, data processing, and local
    persistence tasks for a single connected BLE device. It is responsible for:
    
    - Subscribing to BLE notification characteristics using BleakClient.
    - Receiving and decoding sensor data (assumed to be UTF-8 JSON strings).
    - Parsing data into predefined categories (e.g., IMU, proximity, barometric).
    - Storing data in both in-memory structures and on-disk files (.jsonl format).
    - Performing file rotation every 5 minutes to avoid unbounded growth.
    - Logging metadata and disconnection events for traceability.
    
    Each SensorDevice instance is tied to a unique MAC address and device ID,
    and is managed by a central BLEManager.

    Attributes:
        device (BleakDevice): The BLE device object discovered via BleakScanner.
        client (BleakClient): The active connection to the BLE peripheral.
        config (Dict): Device-specific configuration including UUIDs and sensor types.
        device_id (str): Unique identifier generated from device name and MAC address.
        manager (BLEManager): Reference to the parent manager for global data coordination.
        running (bool): Indicates if notifications are actively running.
        sensor_data (Dict): Stores parsed sensor readings (categorized by type).
        json_file (file object): Active file handle for writing incoming data.
        file_name (str): Name of the current .jsonl file being written.
        start_time (float): Timestamp when the current file was opened (for rotation).
        last_data_time (float): Time the most recent data was received.
        new_data (bool): Flag indicating new data has been received since last save.

    Assumptions:
        - Incoming BLE data is UTF-8 encoded and in JSON format.
        - Sensor types such as 'imu', 'proximity', and 'barometric' are predefined.
        - Data is written in JSON Lines (jsonl) format for efficient streaming/logging.

    Responsibilities:
        - Subscribe to notification UUIDs (defined in config).
        - Invoke _notification_callback on data reception.
        - Store enhanced data to BLEManager and local file.
        - Rotate files every 300 seconds to prevent excessive file sizes.
        - Clean up BLE subscriptions and files on disconnection.
        - Log disconnect events for audit purposes.
    """

    def __init__(self, device, client: BleakClient, config: Dict, device_id: str, manager: BLEManager):
        self.device = device
        self.client = client
        self.config = config
        self.device_id = device_id
        self.manager = manager
        self.running = False
        
        # Multi-sensor data storage
        self.sensor_data = {
            'imu': {'ax': 0.0, 'ay': 0.0, 'az': 0.0, 'gx': 0.0, 'gy': 0.0, 'gz': 0.0},
            'proximity': {'distance_mm': 0.0, 'ambient_light': 0.0},
            'barometric': {'pressure_hpa': 0.0, 'temperature_c': 0.0, 'altitude_m': 0.0}
            # Other 
        }
        
        self.new_data = False
        self.last_data_time = time.time()
        
        # JSON file handling
        self.json_file = None
        self.file_name = None
        self.start_time = time.time()

    # Function 1: Initialize a Device
    async def initialize(self) -> bool:
        try:
            if not self._create_json_file():        # Create JSON file
                return False
            
            await self._start_notifications()       # Initiate BLE Notification
            return True
            
        except Exception as e:
            logger.error(f"[{self.device_id}] Initialization failed: {e}")
            return False

    # Function 2: Initiate BLE Notification
    async def _start_notifications(self):
        characteristic_uuids = self.config.get('characteristic_uuids', [])
        
        # Iterates through each UUID that needs notification
        for uuid in characteristic_uuids:
            try:
                await self.client.start_notify(uuid, self._notification_callback)
                logger.debug(f"[{self.device_id}] Started notification for {uuid}")
            except Exception as e:
                logger.error(f"[{self.device_id}] Failed to start notification for {uuid}: {e}")
                raise
        
        self.running = True
        logger.info(f"[{self.device_id}] All notifications started")

    # Function 3: Process Notification Data
    # received data format
# {
#   "imu": {"ax": 0.0, "ay": 0.0, "az": 0.0, "gx": 0.0, "gy": 0.0, "gz": 0.0},
#   "proximity": {"distance_mm": 0.0, "ambient_light": 0.0},
#   "barometric": {"pressure_hpa": 0.0, "temperature_c": 0.0, "altitude_m": 0.0}
# }
    def _notification_callback(self, sender, data: bytearray):
        try:
            # Assume the BLE device sends JSON data
            json_str = data.decode('utf-8')
            sensor_readings = json.loads(json_str)
            
            # Update sensor data based on received JSON
            if 'imu' in sensor_readings:
                self.sensor_data['imu'].update(sensor_readings['imu'])
            
            if 'proximity' in sensor_readings:
                self.sensor_data['proximity'].update(sensor_readings['proximity'])
            
            if 'barometric' in sensor_readings:
                self.sensor_data['barometric'].update(sensor_readings['barometric'])
            
            # Store in manager's JSON storage
            complete_data = {
                'device_id': self.device_id,
                'device_address': self.device.address,
                'sensor_data': self.sensor_data.copy()
            }
            
            self.manager.store_json_data(self.device_id, complete_data)
            self.new_data = True
            self.last_data_time = time.time()
            
        except json.JSONDecodeError as e:
            logger.error(f"[{self.device_id}] JSON decode error: {e}")
        except Exception as e:
            logger.error(f"[{self.device_id}] Data handling error: {e}")

    # Function 4: Process data (save to local: Permanently retain the original data to prevent loss)
    def process_data(self):
        if self.new_data:
            self._save_to_json_file()               # If new Data, save it to JSONL file
            self.new_data = False
        
        # File rotation
        if time.time() - self.start_time > FILE_ROTATION_INTERVAL:
            self._rotate_json_file()

    # Function 5: Save data
    def _save_to_json_file(self):
        if self.json_file:
            data_entry = {
                'timestamp': datetime.now().isoformat(),    
                'device_id': self.device_id,
                'sensor_data': self.sensor_data.copy()
            }
            
            # Write JSON line
            json.dump(data_entry, self.json_file)           # Write JSON object
            self.json_file.write('\n')                      # Add newline (JSONL format)
            self.json_file.flush()                          # Add newline (JSONL format)

    # Function 6:
    def _create_json_file(self) -> bool:
        # Generate filename with timestamp and MAC
        try:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            mac_clean = self.device.address.replace(':', '')
            filename = f"sensor_data_{self.device_id}_{timestamp}_{mac_clean}.jsonl"
            self.file_name = filename
            
            self.json_file = open(filename, 'w')            # Open file in write mode
            
            # Write metadata header (first line)
            metadata = {
                'metadata': {
                    'gateway_location': GATEWAY_LOC,
                    'device_id': self.device_id,
                    'device_address': self.device.address,
                    'start_time': datetime.now().isoformat(),
                    'sensor_types': ['imu', 'proximity', 'barometric']
                }
            }
            json.dump(metadata, self.json_file)         # Write metadata
            self.json_file.write('\n')                  # newline for JSONL
            
            logger.info(f"[{self.device_id}] JSON file created: {filename}")
            return True
            
        except Exception as e:
            logger.error(f"[{self.device_id}] Failed to create JSON file: {e}")
            return False

    # Function 7: Rotate local storage for every 300 seconds (Create a new file every 5 minutes)
    def _rotate_json_file(self):
        self._close_json_file() 
        self._move_file_to_output()
        
        if self._create_json_file():
            self.start_time = time.time()
            logger.info(f"[{self.device_id}] JSON file rotated")

    # Function 8: Close the current JSONL file handle
    def _close_json_file(self):
        if self.json_file:
            self.json_file.close()
            self.json_file = None

    # Function 9: Move the closed file to output directory
    def _move_file_to_output(self):
        if self.file_name and os.path.exists(self.file_name):
            output_dir = 'json_data_output'                                     # Define output directory
            new_path = os.path.join(output_dir, self.file_name)                 # Create full destination path  
            shutil.move(self.file_name, new_path)                               # Atomic file movement
            logger.info(f"[{self.device_id}] File moved to {new_path}")

    async def cleanup(self):
        if self.running:
            characteristic_uuids = self.config.get('characteristic_uuids', [])
            for uuid in characteristic_uuids:
                try:
                    await self.client.stop_notify(uuid)
                except:
                    pass
            self.running = False
        
        self._close_json_file()
        self._move_file_to_output()
        self._log_disconnect()
        
        logger.info(f"[{self.device_id}] Cleanup completed")

    def _log_disconnect(self):
        with open('disconnect_log.txt', 'a') as f:
            timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            f.write(f"Device: {self.device_id} ({self.device.address}) @ {timestamp}\n")


# Multi-sensor device configurations
sensor_configs = {
    "Sensor1": {
        "target_name": "Device1",
        "service_uuid": "12345678-1234-5678-1234-56789abcdef0",
        "characteristic_uuids": [
            '12345678-1234-5678-1234-56789abcdef1',             # JSON data characteristic
        ],
        "write_uuid": "12345678-1234-5678-1234-56789abcdef8",
        "rssi_threshold": -80,
        "sensor_types": ['imu', 'proximity', 'barometric']      # Add other needed sensors 
    },
    "Sensor2": {
        "target_name": "Device2", 
        "service_uuid": "12345678-1234-5678-1234-56789abcdef0",
        "characteristic_uuids": [
            '12345678-1234-5678-1234-56789abcdef1',
        ],
        "write_uuid": "12345678-1234-5678-1234-56789abcdef8",
        "rssi_threshold": -80,
        "sensor_types": ['imu', 'proximity', 'barometric']
    },
    "Sensor3": {
        "target_name": "Device3",
        "service_uuid": "12345678-1234-5678-1234-56789abcdef0", 
        "characteristic_uuids": [
            '12345678-1234-5678-1234-56789abcdef1',
        ],
        "write_uuid": "12345678-1234-5678-1234-56789abcdef8",
        "rssi_threshold": -80,
        "sensor_types": ['imu', 'proximity', 'barometric']
    }
}

async def main():
    # Create output directories
    os.makedirs('json_data_output', exist_ok=True)
    os.makedirs('aggregated_data_output', exist_ok=True)
    
    manager = BLEManager(sensor_configs)
    
    try:
        manager_task = asyncio.create_task(manager.run())
        await manager_task
    except KeyboardInterrupt:
        logger.info("Program interrupted by user")
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
    finally:
        await manager.disconnect_all()
        logger.info("Program finished")

if __name__ == "__main__":
    try:
        asyncio.run(main())         # Jump into the main event loop
    except KeyboardInterrupt:
        pass