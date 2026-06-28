# K8S Homelab
This is a place for testing anything related to k8s. Including k8s itself, Prometheus, Grafana Loki, and more.

# Stage 1: Implementing Microservices
These services are used to study how to deploy on 8s and scale each service independently. There are two services: 

1. Base service (msa) with two endpoints. One will success and one will fail.
2. Caller service (msb) which accesses msa's service in a frequency.

# Stage 2: Deployment
Deploy msa and msb on k8s. To learn how to scale, the access frequency of msb is adjustable. 
