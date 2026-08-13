#!/bin/bash
# Script de compilacion y despliegue del microservicio en AWS Lambda.
# Requiere: Maven, AWS CLI configurado (aws configure) y AWS SAM CLI.

set -e

echo "==> Compilando el proyecto con Maven (genera el fat jar con Akka incluido)..."
mvn clean package

echo "==> Empaquetando la aplicacion SAM..."
sam build

echo "==> Desplegando en AWS (crea/actualiza la funcion Lambda y el API Gateway)..."
sam deploy --guided \
  --stack-name actor-serverless-lambda \
  --capabilities CAPABILITY_IAM

echo "==> Despliegue completo. Revisa el Output 'ApiUrl' para la URL del endpoint."
