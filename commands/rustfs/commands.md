kubectl apply -f infrastructure/rustfs/rustfs.yaml

kubectl rollout status deployment/rustfs -n lakehouse --timeout=300s
--yesla chai check garxa pod creating hudai xa vanna kura for a specific deployment

kubectl get pods,pvc,svc -n lakehouse
kubectl logs deployment/rustfs -n lakehouse --tail=20


commands to run a job thats creates bucket in rust fs

kubectl rollout status deployment/rustfs -n lakehouse --timeout=60s && \
kubectl delete job create-warehouse-bucket -n lakehouse --ignore-not-found && \
kubectl apply -f infrastructure/rustfs/create-bucket-job.yaml && \
kubectl wait --for=condition=complete job/create-warehouse-bucket -n lakehouse --timeout=240s
kubectl logs job/create-warehouse-bucket -n lakehouse