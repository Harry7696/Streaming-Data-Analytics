import json
from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import sys
import signal

class TeslaDataConsumer:
    def __init__(self):
        self.running = True
        signal.signal(signal.SIGINT, self.signal_handler)
        
        try:
            # Initialize Kafka Consumer
            self.consumer = KafkaConsumer(
                'tesla-telemetry',
                bootstrap_servers=['localhost:9092'],
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                key_deserializer=lambda k: k.decode('utf-8'),
                group_id='tesla-analytics-group',
                auto_offset_reset='latest',
                enable_auto_commit=True,
                consumer_timeout_ms=1000
            )
            
            print("✅ Kafka Consumer initialized successfully!")
            print("📡 Connected to broker: localhost:9092")
            print("📋 Topic: tesla-telemetry")
            print("👥 Consumer Group: tesla-analytics-group")
            
        except Exception as e:
            print(f"❌ Failed to initialize Kafka Consumer: {e}")
            sys.exit(1)
        
        try:
            # Initialize MongoDB connection
            self.mongo_client = MongoClient(
              'mongodb://localhost:27017/',
               serverSelectionTimeoutMS=5000
            )

            
            # Test connection
            self.mongo_client.server_info()
            
            self.db = self.mongo_client['tesla_fleet']
            self.collection = self.db['telemetry_data']
            
            # Create indexes for better performance
            self.collection.create_index("vehicle_id")
            self.collection.create_index("timestamp")
            self.collection.create_index("battery_level_pct")
            
            print("✅ MongoDB connection established!")
            print("🗄️  Database: tesla_fleet")
            print("📊 Collection: telemetry_data")
            print("-" * 60)
            
        except Exception as e:
            print(f"❌ Failed to connect to MongoDB: {e}")
            print("Make sure MongoDB is running with the correct credentials")
            sys.exit(1)
    
    def signal_handler(self, sig, frame):
        """Handle Ctrl+C gracefully"""
        print("\n🛑 Shutdown signal received. Cleaning up...")
        self.running = False
    
    def process_messages(self):
        """Process incoming Kafka messages"""
        print("🚗 Tesla Consumer started. Waiting for messages...")
        print("💡 Press Ctrl+C to stop the consumer")
        print("-" * 60)
        
        message_count = 0
        alert_count = 0
        
        try:
            while self.running:
                # Poll for messages with timeout
                message_batch = self.consumer.poll(timeout_ms=1000)
                
                if not message_batch:
                    print("⏳ Waiting for messages...", end='\r')
                    continue
                
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        if not self.running:
                            break
                            
                        try:
                            data = message.value
                            vehicle_id = message.key
                            message_count += 1
                            
                            # Data enrichment and validation
                            enriched_data = self.enrich_data(data)
                            
                            # Store in MongoDB
                            result = self.collection.insert_one(enriched_data)
                            
                            # Real-time analytics and alerts
                            alerts = self.perform_analytics(enriched_data)
                            if alerts:
                                alert_count += len(alerts)
                            
                            # Display processing status
                            self.display_processing_status(message_count, vehicle_id, data, alerts)
                            
                        except Exception as e:
                            print(f"❌ Error processing message: {e}")
        
        except KeyboardInterrupt:
            pass
        finally:
            print(f"\n📊 Processing Summary:")
            print(f"   Messages Processed: {message_count}")
            print(f"   Alerts Generated: {alert_count}")
            print("🔐 Closing connections...")
            self.consumer.close()
            self.mongo_client.close()
            print("✅ Consumer shut down gracefully.")
    
    def display_processing_status(self, count, vehicle_id, data, alerts):
        """Display processing status with emojis and formatting"""
        battery_emoji = self.get_battery_emoji(data['battery_level_pct'])
        speed_emoji = self.get_speed_emoji(data['speed_kmh'])
        error_emoji = "⚠️" if data['error_codes'] else "✅"
        alert_emoji = "🚨" if alerts else ""
        
        print(f"📥 Msg #{count:3d} | "
              f"Vehicle: {vehicle_id[:8]}... | "
              f"{battery_emoji} Battery: {data['battery_level_pct']:>5.1f}% | "
              f"{speed_emoji} Speed: {data['speed_kmh']:>6.1f} km/h | "
              f"{error_emoji} Errors: {len(data['error_codes'])} | "
              f"💾 Stored {alert_emoji}")
        
        # Display alerts
        for alert in alerts:
            print(f"    {alert}")
    
    def enrich_data(self, data):
        """Enrich data with additional analytics"""
        enriched = data.copy()
        
        # Battery status classification
        battery_level = data['battery_level_pct']
        if battery_level < 20:
            enriched['battery_status'] = 'CRITICAL'
        elif battery_level < 40:
            enriched['battery_status'] = 'LOW'
        elif battery_level < 60:
            enriched['battery_status'] = 'MEDIUM'
        else:
            enriched['battery_status'] = 'HIGH'
        
        # Speed classification
        speed = data['speed_kmh']
        if speed < 30:
            enriched['speed_category'] = 'CITY_DRIVING'
        elif speed < 80:
            enriched['speed_category'] = 'SUBURBAN'
        else:
            enriched['speed_category'] = 'HIGHWAY'
        
        # Error severity classification
        error_count = len(data['error_codes'])
        if error_count >= 2:
            enriched['error_severity'] = 'HIGH'
        elif error_count == 1:
            enriched['error_severity'] = 'MEDIUM'
        else:
            enriched['error_severity'] = 'NONE'
        
        # Risk assessment
        risk_score = 0
        if battery_level < 20:
            risk_score += 3
        elif battery_level < 40:
            risk_score += 1
        
        if error_count > 0:
            risk_score += error_count * 2
        
        if speed > 100:
            risk_score += 1
        
        if risk_score >= 4:
            enriched['risk_level'] = 'HIGH'
        elif risk_score >= 2:
            enriched['risk_level'] = 'MEDIUM'
        else:
            enriched['risk_level'] = 'LOW'
        
        # Processing metadata
        enriched['consumed_at'] = datetime.now().isoformat()
        enriched['risk_score'] = risk_score
        
        return enriched
    
    def perform_analytics(self, data):
        """Perform real-time analytics and generate alerts"""
        alerts = []
        
        # Critical battery alert
        if data['battery_level_pct'] < 15:
            alerts.append(f"🔋 CRITICAL: Low battery ({data['battery_level_pct']:.1f}%)")
        elif data['battery_level_pct'] < 25:
            alerts.append(f"🪫 WARNING: Battery getting low ({data['battery_level_pct']:.1f}%)")
        
        # Error code alerts
        if data['error_codes']:
            error_descriptions = {
                'U0100': 'Lost Communication With ECM/PCM',
                'BMS01': 'Battery Management System Error',
                'P0456': 'Evaporative Emission System Leak Detected (Very Small Leak)'
            }
            
            for error_code in data['error_codes']:
                description = error_descriptions.get(error_code, 'Unknown Error')
                alerts.append(f"⚠️  ERROR {error_code}: {description}")
        
        # Speed alerts
        if data['speed_kmh'] > 120:
            alerts.append(f"🚨 SPEED: Excessive speed ({data['speed_kmh']:.1f} km/h)")
        
        # Risk level alerts
        if data['risk_level'] == 'HIGH':
            alerts.append(f"🚨 HIGH RISK: Vehicle requires immediate attention (Score: {data['risk_score']})")
        
        return alerts
    
    def get_battery_emoji(self, battery_level):
        """Get battery emoji based on level"""
        if battery_level >= 80:
            return "🔋"
        elif battery_level >= 50:
            return "🔋"
        elif battery_level >= 20:
            return "🪫"
        else:
            return "🚨"
    
    def get_speed_emoji(self, speed):
        """Get speed emoji based on speed"""
        if speed < 30:
            return "🚶"  # City speed
        elif speed < 80:
            return "🚗"  # Suburban speed
        else:
            return "🏎️"  # Highway speed

def main():
    print("🚗 Tesla Real-Time Data Consumer")
    print("=" * 60)
    
    consumer = TeslaDataConsumer()
    consumer.process_messages()

if __name__ == "__main__":
    main()