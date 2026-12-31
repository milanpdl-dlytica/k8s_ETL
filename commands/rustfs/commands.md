kubectl apply -f infrastructure/rustfs/rustfs.yaml

kubectl rollout status deployment/rustfs -n lakehouse --timeout=300s
--yesla chai check garxa pod creating hudai xa vanna kura for a specific deployment

kubectl get pods,pvc,svc -n lakehouse
kubectl logs deployment/rustfs -n lakehouse --tail=20