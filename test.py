import pendulum
import yaml
from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator

# Biến này là Dictionary
spark_app_yaml = {
    "apiVersion": "sparkoperator.k8s.io/v1beta2",
    "kind": "SparkApplication",
    "metadata": {
        "name": "airflow-spark-pi",
        "namespace": "airflow"
    },
    "spec": {
        "type": "Scala",
        "mode": "cluster",
        "image": "apache/spark:3.5.0",
        "imagePullPolicy": "IfNotPresent",
        "mainClass": "org.apache.spark.examples.SparkPi",
        "mainApplicationFile": "local:///opt/spark/examples/jars/spark-examples_2.12-3.5.0.jar",
        "sparkVersion": "3.5.0",
        "restartPolicy": {
            "type": "Never"
        },
        "driver": {
            "cores": 1,
            "memory": "512m",
            "serviceAccount": "spark-operator-spark",
        },
        "executor": {
            "cores": 1,
            "instances": 1,
            "memory": "512m",
        }
    }
}

with DAG(
    dag_id='spark_pi_k8s_test',
    default_args={'owner': 'airflow'},
    start_date=pendulum.today('UTC').add(days=-1),
    schedule=None,
    tags=['spark', 'k8s'],
    catchup=False
) as dag:

    submit_job = SparkKubernetesOperator(
        task_id='submit_spark_pi',
        namespace='airflow',
        application_file=yaml.safe_dump(spark_app_yaml), 
        # ----------------------------------------------------
        kubernetes_conn_id='kubernetes_default',
        do_xcom_push=True
    )

    submit_job