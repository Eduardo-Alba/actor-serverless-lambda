package com.unibe.actors;

import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.AbstractBehavior;
import akka.actor.typed.javadsl.ActorContext;
import akka.actor.typed.javadsl.Behaviors;
import akka.actor.typed.javadsl.Receive;

import static com.unibe.actors.Messages.*;

/**
 * Actor worker: procesa una tarea a la vez, de forma completamente aislada.
 *
 * Cada instancia de WorkerActor tiene su propio estado interno
 * (tareasCompletadas) que NUNCA es accedido por otro hilo ni por otro
 * actor directamente; solo se modifica dentro del propio actor al
 * procesar un mensaje de su mailbox. Esto es lo que Akka llama
 * "aislamiento de actores": no hay variables compartidas ni locks,
 * porque cada actor procesa un mensaje a la vez, en su propio turno.
 */
public class WorkerActor extends AbstractBehavior<Command> {

    // Identificador logico del worker (worker-0, worker-1, ...), usado solo para logging.
    private final String workerId;

    // Estado interno privado del actor: no es visible ni modificable desde fuera.
    private int tareasCompletadas = 0;

    /**
     * Fabrica del comportamiento inicial del actor.
     * Behaviors.setup nos da acceso al ActorContext antes de construir la instancia,
     * necesario para poder loguear el arranque/reinicio del worker.
     */
    public static Behavior<Command> create(String workerId) {
        return Behaviors.setup(context -> new WorkerActor(context, workerId));
    }

    private WorkerActor(ActorContext<Command> context, String workerId) {
        super(context);
        this.workerId = workerId;
        // Este log se imprime tanto en el arranque inicial como en cada
        // reinicio que ordene el Supervisor tras un fallo.
        context.getLog().info("[{}] Worker iniciado / reiniciado (tareasCompletadas reseteado a 0)", workerId);
    }

    /**
     * Tabla de despacho: asocia cada tipo de mensaje con el metodo que lo maneja.
     * Akka invoca automaticamente el metodo correspondiente segun la clase del mensaje.
     */
    @Override
    public Receive<Command> createReceive() {
        return newReceiveBuilder()
                .onMessage(SumTask.class, this::onSumTask)
                .onMessage(StringTask.class, this::onStringTask)
                .build();
    }

    /**
     * Maneja una tarea de suma.
     * Si simulateFailure es true, lanza una excepcion a proposito: Akka
     * captura esa excepcion, detiene el actor y delega en la estrategia de
     * supervision configurada por el padre (SupervisorActor), que en este
     * proyecto reinicia al worker.
     */
    private Behavior<Command> onSumTask(SumTask tarea) {
        getContext().getLog().info("[{}] Procesando SumTask: {}", workerId, tarea.numbers());

        if (tarea.simulateFailure()) {
            getContext().getLog().warn("[{}] Simulando fallo intencional para probar supervision", workerId);
            // Excepcion no capturada dentro del actor -> dispara la supervision.
            throw new ArithmeticException("Fallo simulado en " + workerId);
        }

        int suma = tarea.numbers().stream().mapToInt(Integer::intValue).sum();
        tareasCompletadas++;
        tarea.replyTo().tell(new Response(workerId + " calculo la suma = " + suma, true));
        return this; // conserva el mismo comportamiento para el siguiente mensaje
    }

    /**
     * Maneja una tarea de procesamiento de strings (mayusculas, invertir, contar).
     * Una operacion desconocida tambien se trata como fallo, para ilustrar
     * que la supervision no esta atada solo al caso de "sum".
     */
    private Behavior<Command> onStringTask(StringTask tarea) {
        getContext().getLog().info("[{}] Procesando StringTask: '{}' ({})",
                workerId, tarea.text(), tarea.operation());

        String resultado = switch (tarea.operation()) {
            case "upper" -> tarea.text().toUpperCase();
            case "reverse" -> new StringBuilder(tarea.text()).reverse().toString();
            case "count" -> String.valueOf(tarea.text().length());
            default -> throw new IllegalArgumentException("Operacion de string desconocida: " + tarea.operation());
        };

        tareasCompletadas++;
        tarea.replyTo().tell(new Response(workerId + ": " + resultado, true));
        return this;
    }
}
