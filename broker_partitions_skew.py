from confluent_kafka.admin import AdminClient

# Configuration for your Confluent Cluster
conf = {'bootstrap.servers': 'YOUR_BROKER_ENDPOINT:9092'}
admin_client = AdminClient(conf)

def analyze_partition_distribution():
    # Fetch cluster metadata
    metadata = admin_client.list_topics(timeout=10)
    broker_counts = {broker.id: 0 for broker in metadata.brokers.values()}
    
    total_replicas = 0
    
    # Iterate through all 7,782 topics
    for topic_name, topic_metadata in metadata.topics.items():
        for partition_id, partition_metadata in topic_metadata.partitions.items():
            # Count every replica (Replication Factor 3)
            for broker_id in partition_metadata.replicas:
                if broker_id in broker_counts:
                    broker_counts[broker_id] += 1
                    total_replicas += 1

    # Calculate statistics
    avg_partitions = total_replicas / len(broker_counts)
    
    print(f"{'Broker ID':<10} | {'Partition Count':<15} | {'Skew %':<10}")
    print("-" * 40)
    
    for b_id, count in sorted(broker_counts.items()):
        # Skew: How far this broker is from the mathematical average
        skew = ((count - avg_partitions) / avg_partitions) * 100
        print(f"{b_id:<10} | {count:<15} | {skew:>+7.2f}%")

if __name__ == "__main__":
    analyze_partition_distribution()
