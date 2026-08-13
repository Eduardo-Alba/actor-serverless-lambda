package com.unibe.actors;

import akka.actor.typed.ActorSystem;
import akka.actor.typed.javadsl.AskPattern;
import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.APIGatewayProxyRequestEvent;
import com.amazonaws.services.lambda.runtime.events.APIGatewayProxyResponseEvent;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import static com.unibe.actors.Messages.*;

/**
 * Punto de entrada de AWS Lambda.
 *
 * Cuando API Gateway usa integracion "proxy", cada peticion HTTP llega
 * como un APIGatewayProxyRequestEvent (metodo, headers, body como texto)
 * y la funcion debe devolver un APIGatewayProxyResponseEvent (codigo de
 * estado, headers, body como texto).
 *
 * Cuerpo esperado (JSON):
 *   {"operation": "sum", "numbers": [1,2,3], "simulateFailure": false}
 *   {"operation": "string", "text": "hola mundo", "subOperation": "upper"}
 */
public class LambdaHandler implements RequestHandler<APIGatewayProxyRequestEvent, APIGatewayProxyResponseEvent> {

    // El ActorSystem se crea UNA sola vez por contenedor de ejecucion de
    // Lambda (campo static, inicializado fuera de handleRequest). AWS
    // reutiliza el mismo contenedor entre invocaciones "calientes"
    // (warm start), asi que el sistema de actores y sus workers persisten
    // entre peticiones en lugar de recrearse en cada llamada.
    private static final ActorSystem<Command> SISTEMA =
            ActorSystem.create(SupervisorActor.create(), "task-system");

    // Tiempo maximo de espera por una respuesta del sistema de actores
    // antes de considerar la peticion fallida (patron Ask).
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private static final ObjectMapper JSON = new ObjectMapper();

    @Override
    public APIGatewayProxyResponseEvent handleRequest(APIGatewayProxyRequestEvent request, Context context) {
        Map<String, String> headers = new HashMap<>();
        headers.put("Content-Type", "application/json");

        try {
            // 1. Parsear el body JSON de la peticion HTTP.
            Map<?, ?> body = JSON.readValue(request.getBody(), Map.class);
            String operacion = (String) body.get("operation");

            // 2. Despachar la tarea al sistema de actores usando el patron
            //    Ask: convierte un intercambio asincrono actor-a-actor en
            //    un CompletionStage que Lambda puede esperar de forma sincrona.
            CompletionStage<Response> futuro = despacharTarea(operacion, body);
            Response respuesta = futuro.toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

            // 3. Construir la respuesta HTTP.
            Map<String, Object> resultado = new HashMap<>();
            resultado.put("success", respuesta.success());
            resultado.put("result", respuesta.result());

            return new APIGatewayProxyResponseEvent()
                    .withStatusCode(respuesta.success() ? 200 : 500)
                    .withHeaders(headers)
                    .withBody(JSON.writeValueAsString(resultado));

        } catch (Exception e) {
            // Tolerancia a fallos tipica de serverless: la funcion nunca
            // debe "morir" sin responder. Cualquier excepcion (timeout del
            // Ask, JSON invalido, operacion desconocida) se traduce en una
            // respuesta HTTP 500 con el detalle del error, nunca en un
            // crash sin respuesta para el cliente.
            context.getLogger().log("Error procesando la peticion: " + e.getMessage());
            Map<String, Object> error = new HashMap<>();
            error.put("success", false);
            error.put("error", e.getMessage());
            try {
                return new APIGatewayProxyResponseEvent()
                        .withStatusCode(500)
                        .withHeaders(headers)
                        .withBody(JSON.writeValueAsString(error));
            } catch (Exception ex) {
                return new APIGatewayProxyResponseEvent().withStatusCode(500).withBody("{\"success\":false}");
            }
        }
    }

    /**
     * Traduce el JSON de entrada al mensaje de actor correspondiente y lo
     * envia al supervisor mediante AskPattern.ask, que crea un ActorRef
     * temporal para recibir exactamente una Response.
     */
    @SuppressWarnings("unchecked")
    private CompletionStage<Response> despacharTarea(String operacion, Map<?, ?> body) {
        if ("sum".equals(operacion)) {
            List<Integer> numeros = (List<Integer>) body.get("numbers");
            boolean simularFallo = Boolean.TRUE.equals(body.get("simulateFailure"));

            return AskPattern.ask(
                    SISTEMA,
                    replyTo -> new SumTask(numeros, simularFallo, replyTo),
                    TIMEOUT,
                    SISTEMA.scheduler());

        } else if ("string".equals(operacion)) {
            String texto = (String) body.get("text");
            String subOperacion = (String) body.get("subOperation");

            return AskPattern.ask(
                    SISTEMA,
                    replyTo -> new StringTask(texto, subOperacion, replyTo),
                    TIMEOUT,
                    SISTEMA.scheduler());
        }

        throw new IllegalArgumentException("Operacion no soportada: " + operacion);
    }
}
