# k8s

No Kubernetes manifests were used. The pipeline runs in the Onyxia vscode-pyspark service, and the services were launched from the Onyxia catalog.

The namespace quota is 4 CPU and 4 GiB of limits in total, and gold.py needs a service with 4 GiB. The only kubectl commands we ran, from the service terminal:

```bash
# free the quota: scale the leftover lab services to 0
kubectl scale deployment polaris trino-coordinator --replicas=0
kubectl scale statefulset polaris-postgresql --replicas=0
# raise the service to 4 GiB, the pod restarts; <service> from kubectl get statefulsets
kubectl set resources statefulset/<service> -c vscode-pyspark --limits=cpu=4,memory=4Gi
```
