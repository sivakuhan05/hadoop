# Top3Movies

Find top 3 movies by rating in each genre using Hadoop.

## Run (quick local way)

```bash
HADOOP_CP=$(hadoop classpath)
javac -cp "$HADOOP_CP" -d . Top3Movies.java
jar -cvf top3movies.jar *.class

mkdir -p input
cp movies.csv input/
rm -rf output

hadoop jar top3movies.jar Top3Movies input output
cat output/part-r-00000
```

## Notes

- Input file: `movies.csv`
- Main class: `Top3Movies`
