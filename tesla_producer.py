import json
import csv
import time
from kafka import KafkaProducer
from datetime import datetime
import ast
import sys
import os

class TeslaDataProducer:
    def __init__(self):
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=['localhost:9092'],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8'),
                max_block_ms=5000,
                request_timeout_ms=10000
            )
            self.topic = 'tesla-telemetry'
            print("✅ Kafka Producer initialized successfully!")
            print(f"📡 Connected to broker: localhost:9092")
            print(f"📋 Topic: {self.topic}")
            print("-" * 60)
        except Exception as e:
            print(f"❌ Failed to initialize Kafka Producer: {e}")
            sys.exit(1)
    
    def produce_from_csv(self, csv_file_path):
        """Stream data from CSV file"""
        if not os.path.exists(csv_file_path):
            print(f"❌ Error: CSV file '{csv_file_path}' not found!")
            return
        
        print(f"📁 Reading data from: {csv_file_path}")
        print("🚀 Starting data streaming...")
        print("-" * 60)
        
        try:
            message_count = 0
            with open(csv_file_path, 'r') as file:
                reader = csv.DictReader(file)
                
                for row in reader:
                    # Parse error codes safely
                    try:
                        error_codes = ast.literal_eval(row['error_codes']) if row['error_codes'].strip() != '[]' else []
                    except:
                        error_codes = []
                    
                    message = {
                        'vehicle_id': row['vehicle_id'],
                        'timestamp': row['timestamp'],
                        'location': {
                            'latitude': float(row['latitude']),
                            'longitude': float(row['longitude'])
                        },
                        'speed_kmh': float(row['speed_kmh']),
                        'battery_level_pct': float(row['battery_level_pct']),
                        'error_codes': error_codes,
                        'processed_at': datetime.now().isoformat()
                    }
                    
                    # Send message to Kafka
                    future = self.producer.send(
                        self.topic,
                        key=row['vehicle_id'],
                        value=message
                    )
                    
                    message_count += 1
                    
                    # Display progress
                    battery_emoji = self.get_battery_emoji(float(row['battery_level_pct']))
                    speed_status = self.get_speed_status(float(row['speed_kmh']))
                    error_status = "⚠️" if error_codes else "✅"
                    
                    print(f"📤 Msg #{message_count:3d} | "
                          f"Vehicle: {row['vehicle_id'][:8]}... | "
                          f"{battery_emoji} Battery: {row['battery_level_pct']:>5}% | "
                          f"🚗 Speed: {row['speed_kmh']:>6} km/h ({speed_status}) | "
                          f"{error_status} Errors: {len(error_codes)}")
                    
                    # Simulate real-time streaming with small delay
                    time.sleep(0.1)
            
            # Ensure all messages are sent
            self.producer.flush()
            print("-" * 60)
            print(f"✅ Successfully sent {message_count} messages to Kafka!")
            print("📊 Production Summary:")
            print(f"   Total Messages: {message_count}")
            print(f"   Topic: {self.topic}")
            print(f"   Status: All messages delivered")
            
        except Exception as e:
            print(f"❌ Error during production: {e}")
        finally:
            self.producer.close()
            print("🔐 Producer connection closed.")
    
    def get_battery_emoji(self, battery_level):
        """Get battery emoji based on level"""
        if battery_level >= 80:
            return "🔋"
        elif battery_level >= 50:
            return "🔋"
        elif battery_level >= 20:
            return "🪫"
        else:
            return "🪫"
    
    def get_speed_status(self, speed):
        """Get speed status description"""
        if speed < 30:
            return "City"
        elif speed < 80:
            return "Suburban"
        else:
            return "Highway"

def main():
    print("🚗 Tesla Real-Time Data Producer")
    print("=" * 60)
    
    producer = TeslaDataProducer()
    
    # Check if CSV file exists
    csv_file = 'tesla.csv'
    if not os.path.exists(csv_file):
        print(f"❌ CSV file '{csv_file}' not found in current directory!")
        print("Please ensure the Tesla CSV file is in the same directory as this script.")
        return
    
    producer.produce_from_csv(csv_file)

if __name__ == "__main__":
    main()