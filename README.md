# CSL7110 Assignment 1 (WSL + Hadoop 3.3.6 + PySpark)

**Student:** Anup Pandey  
**Roll:** M25DE1011  

This repository contains:
- Hadoop MapReduce (Java): WordCount (Questions 1–9)
- Spark / PySpark scripts (Questions 10–12)

> Do **NOT** commit the large dataset (D184MB). Download/extract locally using the commands below.

---

## 1) Dataset (Zenodo: D184MB.zip)

```bash
mkdir -p ~/CSL7110/Assignment1/data
cd ~/CSL7110/Assignment1/data
wget -O D184MB.zip "https://zenodo.org/records/3360392/files/D184MB.zip?download=1"
unzip -q D184MB.zip -d D184MB

# Verify
ls -la ~/CSL7110/Assignment1/data/D184MB/D184MB/200.txt
```

---

## 2) Hadoop WordCount (Q1–Q9)

### Build jar
```bash
cd hadoop/wordcount

export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export HADOOP_HOME=/home/anup/hadoop/hadoop-3.3.6
export HADOOP_CLASSPATH=$JAVA_HOME/lib/tools.jar

$HADOOP_HOME/bin/hadoop com.sun.tools.javac.Main WordCount.java
jar cfe WordCount.jar WordCount WordCount*.class
```

### Run Q1 sample
```bash
bash run_q1.sh
```

### Run on 200.txt (Q7)
```bash
bash run_200.sh
```

### Run split.maxsize experiments (Q9)
```bash
bash run_q9.sh
```

---

## 3) PySpark (Q10–Q12)

### Create venv and install dependencies (Python 3.12 compatible)
```bash
cd spark
python3 -m venv .venv
source .venv/bin/activate

pip install pyspark==3.5.8 "numpy<2" setuptools wheel packaging
```

### Run Q10
```bash
python q10_metadata.py | tee q10_output.log
```

### Run Q11
```bash
export SPARK_LOCAL_IP=127.0.0.1
export SETUPTOOLS_USE_DISTUTILS=local

python 11_tfidf_similarity.py \
  --data /home/anup/CSL7110/Assignment1/data/D184MB/D184MB \
  --target 10.txt --topk 5 | tee q11_output.log
```

### Run Q12
```bash
python 12_author_influence.py \
  --data /home/anup/CSL7110/Assignment1/data/D184MB/D184MB \
  --window 5 | tee q12_output.log
```
