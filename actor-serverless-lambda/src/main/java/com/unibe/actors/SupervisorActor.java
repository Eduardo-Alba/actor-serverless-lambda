package com.unibe.actors;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.SupervisorStrategy;
import akka.actor.typed.javadsl.AbstractBehavior;
import akka.actor.typed.javadsl.ActorContext;
import akka.actor.typed.javadsl.Behaviors;
import akka.actor.typed.javadsl.Receive;

import java.util.ArrayList;
import java.util.List;

import static com.unibe.actors.Messages.*;

/**
 * Actor supervisor: crea un pool fijo de workers y les reparte el trabajo
 * en round-robin. Su segunda responsabilidad, la mas importante para este
 * ejercicio, es la SUPERVISION: decide que hacer cuando un worker hijo
 * falla.
 *
 * En Akka Typed la supervision se declara al momento de crear (spawn) el
 * hijo, envolviendo su Behavior con Behaviors.supervise(...).onFailure(...).
 * No es el padre quien "detecta" el error con un try/catch: es el propio
 * sistema de actores el que intercepta la excepcion no controlada del hijo
 * y aplica la estrategia configurada, en este caso REINICIAR al worker.
 */
public class SupervisorActor extends AbstractBehavior<Command> {

    // Tamano fijo del pool de workers administrados por este supervisor.
    private static final int POOL_SIZE = 3;

    // Referencias (ActorRef) a los workers hijos. Un ActorRef es una direccion
    // a la que se pueden enviar mensajes; nunca es una referencia directa al objeto.
    private final List<ActorRef<Command>> workers = new ArrayList<>();

    // Indice del proximo worker a usar (reparto round-robin).
    private int siguienteWorker = 0;

    public static Behavior<Command> create() {
        return Behaviors.setup(SupervisorActor::new);
    }

    private SupervisorActor(ActorContext<Command> context) {
        super(context);

        for (int i = 0; i < POOL_SIZE; i++) {
            String workerId = "worker-" + i;

            // Estrategia de supervision: ante CUALQUIER excepcion no controlada
            // del worker, Akka lo reinicia automaticamente (nueva instancia,
            // estado interno limpio, mismo ActorRef/direccion de correo).
            Behavior<Command> comportamientoSupervisado =
                    Behaviors.supervise(WorkerActor.create(workerId))
                            .onFailure(Exception.class, SupervisorStrategy.restart());

            ActorRef<Command> worker = context.spawn(comportamientoSupervisado, workerId);
            workers.add(worker);
        }

        context.getLog().info("SupervisorActor iniciado con {} workers supervisados", POOL_SIZE);
    }

    @Override
    public Receive<Command> createReceive() {
        return newReceiveBuilder()
                .onMessage(SumTask.class, this::despachar)
                .onMessage(StringTask.class, this::despachar)
                .build();
    }

    /**
     * Reparte cualquier tarea entrante al siguiente worker disponible,
     * siguiendo un esquema round-robin simple. El supervisor NO procesa
     * la tarea: solo la reenvia (tell) al worker correspondiente.
     */
    private Behavior<Command> despachar(Command tarea) {
        ActorRef<Command> destino = workers.get(siguienteWorker);
        siguienteWorker = (siguienteWorker + 1) % workers.size();

        getContext().getLog().info("Supervisor despachando tarea a {}", destino.path().name());
        destino.tell(tarea);
        return this;
    }
}
