#!/bin/bash

if [ "$#" -ne 2 ]; then
    echo "Użycie: $0 <input_dir1> <output_dir3>"
    exit 1
fi

INPUT_DIR=$1
OUTPUT_DIR=$2

echo "Usuwanie istniejącego katalogu wyjściowego: $OUTPUT_DIR"
hadoop fs -rm -r -f $OUTPUT_DIR

echo "Uruchamianie zadania MapReduce..."
hadoop jar TeamSeasonStats.jar com.example.bigdata.TeamSeasonStats $INPUT_DIR $OUTPUT_DIR

if [ $? -eq 0 ]; then
    echo "Zadanie MapReduce zakończone sukcesem."
else
    echo "Zadanie MapReduce nie powiodło się."
    exit 1
fi