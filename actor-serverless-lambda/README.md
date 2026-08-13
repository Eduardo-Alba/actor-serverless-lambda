# Actor Model + Serverless — Actividad Semana 14

Microservicio basado en el **Modelo de Actores** (Akka Typed, Java) desplegado
como funcion **serverless** en AWS Lambda, expuesto mediante API Gateway.

## Arquitectura

```
Cliente HTTP → API Gateway → AWS Lambda (LambdaHandler)
                                   │  AskPattern.ask(...)
                                   ▼
                          SupervisorActor (crea y supervisa)
                             │        │        │
                        worker-0  worker-1  worker-2
```

- `SupervisorActor`: crea un pool de 3 `WorkerActor`, los supervisa y les
  reparte las tareas en round-robin.
- `WorkerActor`: procesa tareas de suma (`sum`) o de texto (`string`). Puede
  fallar intencionalmente (`simulateFailure: true`) para probar el reinicio.
- `LambdaHandler`: expone el sistema de actores como endpoint HTTP.

## Estructura del repositorio

```
actor-serverless-lambda/
├── pom.xml                 # dependencias (Akka, AWS Lambda SDK) y build del fat jar
├── template.yaml            # plantilla AWS SAM (funcion Lambda + API Gateway)
├── deploy.sh                 # script de build + despliegue
└── src/main/java/com/unibe/actors/
    ├── Messages.java         # protocolo de mensajes entre actores
    ├── WorkerActor.java      # actor worker
    ├── SupervisorActor.java  # actor supervisor
    └── LambdaHandler.java    # entry point de AWS Lambda
```

## Requisitos

- JDK 17+
- Maven 3.8+
- AWS CLI configurado con credenciales validas (`aws configure`)
- AWS SAM CLI (para desplegar con `template.yaml`)

## Compilar

```bash
mvn clean package
```

Esto genera `target/actor-serverless-lambda.jar`, un fat jar con Akka y el
resto de dependencias incluidas (necesario porque Lambda no resuelve
dependencias externas en tiempo de ejecucion).

## Probar localmente con SAM

```bash
sam local invoke ActorTaskFunction --event events/sum-ok.json
sam local invoke ActorTaskFunction --event events/sum-fail.json
sam local start-api   # levanta el endpoint en http://localhost:3000/tareas
```

Ejemplo de invocacion local por HTTP una vez levantado `sam local start-api`:

```bash
curl -X POST http://localhost:3000/tareas \
  -H "Content-Type: application/json" \
  -d '{"operation":"sum","numbers":[10,20,30],"simulateFailure":false}'

curl -X POST http://localhost:3000/tareas \
  -H "Content-Type: application/json" \
  -d '{"operation":"string","text":"hola mundo","subOperation":"upper"}'

# Fuerza el fallo intencional de un worker para verificar el reinicio automatico
curl -X POST http://localhost:3000/tareas \
  -H "Content-Type: application/json" \
  -d '{"operation":"sum","numbers":[1,2,3],"simulateFailure":true}'
```

## Desplegar en AWS

```bash
chmod +x deploy.sh
./deploy.sh
```

`sam deploy --guided` pedira el nombre del stack, la region y confirmara los
recursos IAM antes de crear la funcion Lambda y el API Gateway.

## Formato de peticion/respuesta

**Peticion (sum):**
```json
{ "operation": "sum", "numbers": [1, 2, 3], "simulateFailure": false }
```

**Peticion (string):**
```json
{ "operation": "string", "text": "hola mundo", "subOperation": "upper" }
```
`subOperation` acepta `upper`, `reverse` o `count`.

**Respuesta exitosa:**
```json
{ "success": true, "result": "worker-1 calculo la suma = 6" }
```

**Respuesta de error** (timeout, JSON invalido, worker en reinicio, etc.):
```json
{ "success": false, "error": "mensaje del error" }
```
