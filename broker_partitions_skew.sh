#!/bin/bash

# Configuration
BOOTSTRAP="your-broker-dns:9092"
CONFIG_FILE="admin-client.properties"

echo "Step 1: Extracting partition metadata from 7,782 topics..."

# Temporary file to store the counts
TMP_FILE=$(mktemp)

# Pull metadata and count replicas per broker
kafka-topics --bootstrap-server $BOOTSTRAP \
             --command-config $CONFIG_FILE \
             --describe | \
grep "Replicas:" | \
awk -F'Replicas:' '{print $2}' | \
awk '{print $1}' | \
tr ',' '\n' | \
sort | uniq -c > "$TMP_FILE"

# Calculate total and average
TOTAL_REPLICAS=$(awk '{sum += $1} END {print sum}' "$TMP_FILE")
BROKER_COUNT=$(wc -l < "$TMP_FILE")

# Avoid division by zero if metadata fetch fails
if [ "$BROKER_COUNT" -eq 0 ]; then
    echo "Error: No broker metadata found. Check your SASL/SSL config."
    exit 1
fi

AVG_PARTITIONS=$(echo "$TOTAL_REPLICAS / $BROKER_COUNT" | bc)

echo "------------------------------------------------------------"
echo "Total Partition Replicas: $TOTAL_REPLICAS"
echo "Ideal Average per Broker: $AVG_PARTITIONS"
echo "------------------------------------------------------------"
printf "%-10s | %-15s | %-10s\n" "Broker ID" "Count" "Skew %"
echo "------------------------------------------------------------"

while read -r COUNT BID; do
    # Calculate Skew: ((Count - Avg) / Avg) * 100
    SKEW=$(echo "scale=2; (($COUNT - $AVG_PARTITIONS) * 100) / $AVG_PARTITIONS" | bc)
    printf "%-10s | %-15s | %-10s%%\n" "$BID" "$COUNT" "$SKEW"
done < "$TMP_FILE"

rm "$TMP_FILE"
