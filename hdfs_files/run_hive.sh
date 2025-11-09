#!/bin/bash

SCRIPT_DIR=$(dirname "$0")

if [ "$#" -ne 3 ]; then
    echo "Użycie: $0 <input_dir3> <input_dir4> <output_dir6>"
    exit 1
fi

INPUT_DIR3=$1
INPUT_DIR4=$2
OUTPUT_DIR6=$3

echo "Usuwanie istniejacego katalogu wyjśxiowego: $OUTPUT_DIR6"
hadoop fs -rm -r -f $OUTPUT_DIR6

echo "Uruchamianie skryptu Hive..."
beeline -u jdbc:hive2://localhost:10000/default \
    --hiveconf input_dir3=$INPUT_DIR3 \
    --hiveconf input_dir4=$INPUT_DIR4 \
    --hiveconf output_dir6=$OUTPUT_DIR6 \
    -f $SCRIPT_DIR/hive.hql

# Sprawdzenie kodu wyjścia
if [ $? -eq 0 ]; then
    echo "Skrypt Hive zakończony sukcesem."
else
    echo "Skrypt Hive nie powiódł się."
    exit 1
fi