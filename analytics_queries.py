from pymongo import MongoClient
from datetime import datetime, timedelta
import json
import sys

class TeslaAnalytics:
    def __init__(self):
        try:
            self.client = MongoClient(
                'mongodb://admin:password@localhost:27017/',
                serverSelectionTimeoutMS=5000
            )
            # Test connection
            self.client.server_info()
            
            self.db = self.client['tesla_fleet']
            self.collection = self.db['telemetry_data']
            
            print("✅ MongoDB Analytics Connection established!")
            print("🗄️  Database: tesla_fleet")
            print("📊 Collection: telemetry_data")
            print("-" * 60)
            
        except Exception as e:
            print(f"❌ Failed to connect to MongoDB: {e}")
            print("Make sure MongoDB is running with the correct credentials")
            sys.exit(1)
    
    def get_document_count(self):
        """Get total number of documents in collection"""
        count = self.collection.count_documents({})
        print(f"📈 Total Records in Database: {count:,}")
        return count
    
    def get_fleet_status(self):
        """Get real-time fleet status"""
        print("🚗 Fleet Battery Status Analysis:")
        print("-" * 40)
        
        pipeline = [
            {
                "$group": {
                    "_id": "$battery_status",
                    "count": {"$sum": 1},
                    "avg_battery": {"$avg": "$battery_level_pct"},
                    "min_battery": {"$min": "$battery_level_pct"},
                    "max_battery": {"$max": "$battery_level_pct"}
                }
            },
            {"$sort": {"avg_battery": -1}}
        ]
        
        results = list(self.collection.aggregate(pipeline))
        
        if not results:
            print("❌ No data found in the database")
            return
        
        total_vehicles = sum(result['count'] for result in results)
        
        for result in results:
            status = result['_id']
            count = result['count']
            avg_battery = result['avg_battery']
            min_battery = result['min_battery']
            max_battery = result['max_battery']
            percentage = (count / total_vehicles) * 100
            
            # Status emoji
            emoji = {
                'HIGH': '🔋',
                'MEDIUM': '🔋',
                'LOW': '🪫',
                'CRITICAL': '🚨'
            }.get(status, '❓')
            
            print(f"  {emoji} {status:8} | "
                  f"Count: {count:3d} ({percentage:5.1f}%) | "
                  f"Avg: {avg_battery:5.1f}% | "
                  f"Range: {min_battery:5.1f}%-{max_battery:5.1f}%")
    
    def get_speed_analysis(self):
        """Analyze vehicle speed patterns"""
        print("\n🚗 Speed Category Analysis:")
        print("-" * 40)
        
        pipeline = [
            {
                "$group": {
                    "_id": "$speed_category",
                    "count": {"$sum": 1},
                    "avg_speed": {"$avg": "$speed_kmh"},
                    "max_speed": {"$max": "$speed_kmh"}
                }
            },
            {"$sort": {"avg_speed": 1}}
        ]
        
        results = list(self.collection.aggregate(pipeline))
        
        for result in results:
            category = result['_id']
            count = result['count']
            avg_speed = result['avg_speed']
            max_speed = result['max_speed']
            
            # Category emoji
            emoji = {
                'CITY_DRIVING': '🚶',
                'SUBURBAN': '🚗',
                'HIGHWAY': '🏎️'
            }.get(category, '❓')
            
            print(f"  {emoji} {category:12} | "
                  f"Count: {count:3d} | "
                  f"Avg: {avg_speed:6.1f} km/h | "
                  f"Max: {max_speed:6.1f} km/h")
    
    def get_error_summary(self):
        """Get error code summary"""
        print("\n⚠️  Error Code Analysis:")
        print("-" * 40)
        
        # First, get vehicles with errors
        vehicles_with_errors = self.collection.count_documents({"error_codes": {"$ne": []}})
        total_vehicles = self.collection.count_documents({})
        error_rate = (vehicles_with_errors / total_vehicles) * 100 if total_vehicles > 0 else 0
        
        print(f"📊 Error Statistics:")
        print(f"   Vehicles with errors: {vehicles_with_errors} ({error_rate:.1f}%)")
        print(f"   Vehicles without errors: {total_vehicles - vehicles_with_errors}")
        print()
        
        # Error code breakdown
        pipeline = [
            {"$match": {"error_codes": {"$ne": []}}},
            {"$unwind": "$error_codes"},
            {
                "$group": {
                    "_id": "$error_codes",
                    "count": {"$sum": 1},
                    "vehicles": {"$addToSet": "$vehicle_id"}
                }
            },
            {"$sort": {"count": -1}}
        ]
        
        results = list(self.collection.aggregate(pipeline))
        
        if not results:
            print("✅ No error codes found in the fleet!")
            return
        
        error_descriptions = {
            'U0100': 'Lost Communication With ECM/PCM',
            'BMS01': 'Battery Management System Error',
            'P0456': 'Evaporative Emission System Leak (Small)'
        }
        
        print("Error Code Details:")
        for result in results:
            error_code = result['_id']
            count = result['count']
            unique_vehicles = len(result['vehicles'])
            description = error_descriptions.get(error_code, 'Unknown Error Code')
            
            print(f"  🔴 {error_code}: {description}")
            print(f"     Occurrences: {count} | Affected Vehicles: {unique_vehicles}")
    
    def get_risk_analysis(self):
        """Analyze vehicle risk levels"""
        print("\n🚨 Risk Level Analysis:")
        print("-" * 40)
        
        pipeline = [
            {
                "$group": {
                    "_id": "$risk_level",
                    "count": {"$sum": 1},
                    "avg_risk_score": {"$avg": "$risk_score"},
                    "vehicles": {"$addToSet": "$vehicle_id"}
                }
            },
            {"$sort": {"avg_risk_score": -1}}
        ]
        
        results = list(self.collection.aggregate(pipeline))
        
        for result in results:
            risk_level = result['_id']
            count = result['count']
            avg_score = result['avg_risk_score']
            unique_vehicles = len(result['vehicles'])
            
            # Risk emoji
            emoji = {
                'HIGH': '🚨',
                'MEDIUM': '⚠️',
                'LOW': '✅'
            }.get(risk_level, '❓')
            
            print(f"  {emoji} {risk_level:6} Risk | "
                  f"Records: {count:3d} | "
                  f"Vehicles: {unique_vehicles:3d} | "
                  f"Avg Score: {avg_score:.1f}")
    
    def get_recent_activity(self, limit=10):
        """Get most recent vehicle activity"""
        print(f"\n📡 Recent Vehicle Activity (Last {limit} records):")
        print("-" * 60)
        
        recent_data = self.collection.find().sort("consumed_at", -1).limit(limit)
        
        for i, record in enumerate(recent_data, 1):
            vehicle_id = record.get('vehicle_id', 'Unknown')[:8]
            battery = record.get('battery_level_pct', 0)
            speed = record.get('speed_kmh', 0)
            errors = len(record.get('error_codes', []))
            risk = record.get('risk_level', 'Unknown')
            timestamp = record.get('consumed_at', 'Unknown')
            
            # Format timestamp
            try:
                dt = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
                time_str = dt.strftime('%H:%M:%S')
            except:
                time_str = 'Unknown'
            
            risk_emoji = {'HIGH': '🚨', 'MEDIUM': '⚠️', 'LOW': '✅'}.get(risk, '❓')
            
            print(f"  {i:2d}. {vehicle_id}... | "
                  f"🔋{battery:5.1f}% | "
                  f"🚗{speed:6.1f}km/h | "
                  f"⚠️{errors} | "
                  f"{risk_emoji}{risk:6} | "
                  f"⏰{time_str}")
    
    def get_geographic_distribution(self):
        """Analyze geographic distribution of vehicles"""
        print(f"\n🌍 Geographic Distribution Analysis:")
        print("-" * 40)
        
        pipeline = [
            {
                "$group": {
                    "_id": None,
                    "min_lat": {"$min": "$location.latitude"},
                    "max_lat": {"$max": "$location.latitude"},
                    "min_lng": {"$min": "$location.longitude"},
                    "max_lng": {"$max": "$location.longitude"},
                    "avg_lat": {"$avg": "$location.latitude"},
                    "avg_lng": {"$avg": "$location.longitude"},
                    "total_records": {"$sum": 1}
                }
            }
        ]
        
        result = list(self.collection.aggregate(pipeline))
        
        if result:
            data = result[0]
            print(f"📍 Coordinate Ranges:")
            print(f"   Latitude:  {data['min_lat']:8.6f} to {data['max_lat']:8.6f}")
            print(f"   Longitude: {data['min_lng']:8.6f} to {data['max_lng']:8.6f}")
            print(f"   Center:    {data['avg_lat']:8.6f}, {data['avg_lng']:8.6f}")
            print(f"   Coverage:  ~{abs(data['max_lat'] - data['min_lat']) * 111:.1f} x {abs(data['max_lng'] - data['min_lng']) * 111:.1f} km")

def main():
    print("🚗 Tesla Fleet Analytics Dashboard")
    print("=" * 60)
    
    analytics = TeslaAnalytics()
    
    # Check if we have data
    count = analytics.get_document_count()
    if count == 0:
        print("\n❌ No data found in the database!")
        print("Please run the producer and consumer first to populate data.")
        return
    
    print()
    
    # Run all analytics
    analytics.get_fleet_status()
    analytics.get_speed_analysis()
    analytics.get_error_summary()
    analytics.get_risk_analysis()
    analytics.get_recent_activity()
    analytics.get_geographic_distribution()
    
    print("\n" + "=" * 60)
    print("✅ Analytics completed successfully!")

if __name__ == "__main__":
    main()