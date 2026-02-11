# Progetto Scalable and Cloud Programming - Analisi Co-occorrenze Terremoti
Autore : Capone Orazio Andrea
## Istruzioni per la compilazione
Nella directory del progetto per compilare eseguire

``` bash
sbt package
```
Il jar risultante sarà in 
```
project/target/scala-2.12/terremoti_2.12-1.0.jar
```
Le versioni di Scala e Spark sono determinate da quelle presenti su DataProc

## Istruzione per la creazione di un bucket e copia dei file

Per la creazione di un bucket
```bash
gcloud storage buckets create gs://scalable2526_bucket \
    --location=europe-west12 \
    --default-storage-class=STANDARD \
    --uniform-bucket-level-access
```

Per copiare dei file dalla directory del progetto al bucket
``` bash
gcloud storage cp target/scala-2.12/terremoti_2.12-1.0.jar gs://scalable2526_bucket/terremoti.jar
gcloud storage cp dataset-earthquakes-full.csv gs://scalable2526_bucket/dataset-earthquakes-full.csv
```

## Istruzioni per la creazione di un cluster

Per creare un cluster DataProc, **--num-workers** definisce il numero di workers (nel nostro caso è possibile creare da 2 a 4 workers)
```bash
gcloud dataproc clusters create cluster-scalable2526 \
    --region=europe-west12 \
    --num-workers 4 \
    --master-boot-disk-size 240 \
    --worker-boot-disk-size 240 \
    --master-machine-type=n2-standard-4 \
    --worker-machine-type=n2-standard-4
```

Assicurarsi di settare correttamente la policy in caso di problemi con l'esecuzione dei job
``` bash
gcloud projects add-iam-policy-binding scalable2526 \
    --member="serviceAccount:..." \
    --role="roles/dataproc.worker"
```

## Istruzioni per lanciare il job

Per lanciare un job eseguire il seguente comando.
Il programma richiede 3 parametri obbligatori:

1. **Input path**: percorso del dataset CSV su GCS
2. **Output path**: percorso del file di output su GCS
3. **Partition multiplier**: parametro moltiplicato per `spark.sparkContext.defaultParallelism`
``` bash
gcloud dataproc jobs submit spark \
    --cluster=cluster-scalable2526 \
    --region=europe-west12 \
    --jar=gs://scalable2526_bucket/terremoti.jar \
    -- \
    gs://scalable2526_bucket/dataset-earthquakes-full.csv \
    gs://scalable2526_bucket/result-full.csv \
    96
```

## Gestione dei buckets

Si possono visualizzare i propri buckets con 
```bash
gcloud storage ls
```

Per rimuovere un bucket
```bash
gcloud storage rm -r  gs://scalable2526_bucket
```

## Eliminazione del cluster 
``` bash
gcloud dataproc clusters delete cluster-scalable2526 --region=europe-west12
```