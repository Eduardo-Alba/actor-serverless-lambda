package com.unibe.actors;

import akka.actor.typed.ActorRef;

import java.util.List;

/**
 * Protocolo de mensajes compartido entre el Supervisor y los Workers.
 *
 * En el Modelo de Actores la unica forma de comunicacion permitida es el
 * paso de mensajes inmutables; nunca se comparte memoria ni se exponen
 * metodos publicos que otro actor pueda invocar directamente. Por eso
 * todo el "contrato" entre actores se modela aqui como una jerarquia
 * sellada de tipos (Command) y un tipo de respuesta (Response).
 */
public interface Messages {

    /** Interfaz raiz de todos los mensajes que un Worker o el Supervisor pueden recibir. */
    interface Command {}

    /**
     * Tarea de suma de una lista de enteros.
     *
     * @param numbers         lista de numeros a sumar
     * @param simulateFailure si es true, el worker lanza una excepcion a
     *                        proposito para que el Supervisor lo reinicie
     * @param replyTo         direccion (ActorRef) a la que se envia la respuesta
     */
    record SumTask(List<Integer> numbers, boolean simulateFailure, ActorRef<Response> replyTo)
            implements Command {}

    /**
     * Tarea de procesamiento de texto.
     *
     * @param text      cadena de entrada
     * @param operation operacion a aplicar: "upper", "reverse" o "count"
     * @param replyTo   direccion a la que se envia la respuesta
     */
    record StringTask(String text, String operation, ActorRef<Response> replyTo)
            implements Command {}

    /**
     * Mensaje de respuesta que un Worker envia de vuelta a quien pidio la tarea
     * (en este proyecto, el LambdaHandler mediante el patron Ask).
     *
     * @param result  texto con el resultado o el mensaje de error
     * @param success true si la tarea se proceso correctamente
     */
    record Response(String result, boolean success) {}
}
