# Monitoring Spark Applications with Prometheus and JMX Exporter

Spark Operator supports exporting Spark metrics in Prometheus format using the [JMX Prometheus Exporter](https://github.com/prometheus/jmx_exporter). This allows detailed monitoring of your Spark drivers and executors with tools like Prometheus and Grafana.

:::{admonition} Warning
:class: warning

The older documentation in [Kubeflow's monitoring section](https://kubeflow.github.io/spark-operator/docs/user-guide.html#monitoring) is outdated and fails with newer Spark images. This updated guide addresses [Issue #2380](https://github.com/kubeflow/spark-operator/issues/2380).
:::

## 1. Build a Spark Image with the JMX Exporter Jar

Start by building a custom Docker image that includes the JMX Prometheus Java agent.

**Dockerfile example:**

```Dockerfile
ARG SPARK_IMAGE=docker.io/apache/spark:4.2.1
FROM ${SPARK_IMAGE}

# Switch to user root so we can add additional jars and configuration files.
USER root

# Setup for the Prometheus JMX exporter.
ENV JMX_EXPORTER_AGENT_VERSION=1.7.0
ADD https://github.com/prometheus/jmx_exporter/releases/download/${JMX_EXPORTER_AGENT_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_AGENT_VERSION}.jar /opt/spark/jars
RUN chmod 644 /opt/spark/jars/jmx_prometheus_javaagent-${JMX_EXPORTER_AGENT_VERSION}.jar

# Switch back to the non-root spark user (UID 185) of the base image.
USER spark
```

Build and push the image:

```bash
docker build -t <your-repo>/spark-jmx:4.2.1 .
docker push <your-repo>/spark-jmx:4.2.1
```

---

## 2. Configure the SparkApplication with Monitoring Enabled

Use the `monitoring.prometheus` section to enable the JMX exporter in both the driver and executor containers.

**SparkApplication YAML example:**

```yaml
apiVersion: "sparkoperator.k8s.io/v1beta2"
kind: SparkApplication
metadata:
  name: spark-pi
spec:
  type: Java
  mode: cluster
  image: "<your-repo>/spark-jmx:4.2.1"
  imagePullPolicy: Always
  mainClass: org.apache.spark.examples.SparkPi
  mainApplicationFile: "local:///opt/spark/examples/jars/spark-examples.jar"
  sparkVersion: "4.2.1"
  driver:
    cores: 1
    coreLimit: "1200m"
    memory: "512m"
    labels:
      version: 4.2.1
    serviceAccount: spark-operator-spark
  executor:
    cores: 1
    instances: 1
    memory: "512m"
    labels:
      version: 4.2.1
  monitoring:
    exposeDriverMetrics: true
    exposeExecutorMetrics: true
    prometheus:
      jmxExporterJar: "/opt/spark/jars/jmx_prometheus_javaagent-1.7.0.jar"
      port: 8090
```

---

## 3. Access and Monitor Metrics

### Prometheus Scraping

Set up a `PodMonitor` or `ServiceMonitor` to scrape the metrics:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PodMonitor
metadata:
  name: spark-pi
spec:
  selector:
    matchExpressions:
      - key: "spark-role"
        operator: "Exists"
  podMetricsEndpoints:
    - port: jmx-exporter
```

### Network Policy for Executors

Starting with Spark 4.2, `spark-submit` [creates a `NetworkPolicy`](https://spark.apache.org/docs/4.2.1/core-migration-guide.html#upgrading-from-core-41-to-42) for each application so that its executor pods only accept connections from the driver and the other executors of that application. What matters is the Spark version that submits the application, not the one in the application image: by default the operator runs `spark-submit` from its own image, which contains Spark 4.2 since Spark Operator 2.6.0. On a cluster that enforces network policies, Prometheus can then scrape the driver but not the executors.

To let Prometheus scrape the executors, create the following `NetworkPolicy` in the namespace of the application. It opens the metrics port of the executors to the `monitoring` namespace, where Prometheus runs in this guide. Replace `spark-pi` with the name of your `SparkApplication`, and adjust `monitoring` and the port `8090` if yours differ:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: spark-pi-executor-metrics
spec:
  podSelector:
    matchLabels:
      sparkoperator.k8s.io/app-name: spark-pi
      spark-role: executor
  ingress:
    - from:
        - podSelector:
            matchLabels:
              sparkoperator.k8s.io/app-name: spark-pi
    - from:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: monitoring
      ports:
        - protocol: TCP
          port: 8090
```

The first rule keeps the executors reachable from the pods of their own application even if Spark does not create its own policy. Alternatively, add `spark.kubernetes.driver.pod.excludedFeatureSteps: org.apache.spark.deploy.k8s.features.NetworkPolicyFeatureStep` to `.spec.sparkConf` so that Spark does not create its policy. This removes the isolation for that application: its executors accept connections from any pod again, unless another `NetworkPolicy` restricts them.

## 4. Quick Access to Grafana and Prometheus

Before accessing dashboards, make sure you have a Prometheus stack installed and configured.

> ℹ️ **Note**: You need to install a Prometheus stack to collect and visualize metrics.
>
> A good option is the [kube-prometheus-stack Helm chart](https://github.com/prometheus-community/helm-charts/tree/main/charts/kube-prometheus-stack).
>
> In your `values.yaml`, be sure to set the following to ensure Prometheus scrapes `PodMonitor` and `ServiceMonitor` objects cluster-wide:
>
> ```yaml
> serviceMonitorSelectorNilUsesHelmValues: false
> podMonitorSelectorNilUsesHelmValues: false
> ```

### Access Grafana:

```bash
kubectl port-forward $(kubectl get pods --selector=app.kubernetes.io/name=grafana -n monitoring --output=jsonpath="{.items..metadata.name}") -n monitoring 3001:3000

# Visit:
http://localhost:3001
# Login: admin / prom-operator

# Then import dashboard inside Grafana https://grafana.com/grafana/dashboards/23304
# Dashboard ID is: 23304
```

### Access Prometheus:

```bash
kubectl port-forward -n monitoring prometheus-prometheus-stack-kube-prom-prometheus-0 9090

# Visit:
http://localhost:9090
```

## 5. Troubleshooting

```bash
# Check prometheus exporter behavior
kubectl exec -it -n spark <driver-pod-name> -- curl http://localhost:8090/metrics

# Access prometheus exporter configuration
kubectl exec -it -n spark <driver-pod-name> -- cat /etc/metrics/conf/prometheus.yaml

# Check metrics are available inside Prometheus database
kubectl run -i --rm --tty shell --image=curlimages/curl -- sh
METRIC_NAME="spark_driver_livelistenerbus_queue_appstatus_size_type_gauges"
curl "http://prometheus-stack-kube-prom-prometheus.monitoring:9090/api/v1/query?query=$METRIC_NAME"
```

## Summary

| Step | Description |
|------|-------------|
| 1️⃣  | Build a custom Spark image with `jmx_prometheus_javaagent` |
| 2️⃣  | Use the `monitoring.prometheus` section in your SparkApplication |
| 3️⃣  | Use `PodMonitor` or `ServiceMonitor` to scrape metrics |
| 4️⃣  | Access Grafana and Prometheus via port-forward or SSH |
| 5️⃣  | Troubleshoot with `curl` and `kubectl exec` |
