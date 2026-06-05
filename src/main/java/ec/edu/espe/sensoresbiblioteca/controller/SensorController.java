package ec.edu.espe.sensoresbiblioteca.controller;

import ec.edu.espe.sensoresbiblioteca.model.SensorReading;
import ec.edu.espe.sensoresbiblioteca.service.SensorService;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Instant;

@RestController
@RequestMapping("api/sensors")
public class SensorController {

    private final SensorService sensorService;

    // 1. Agregamos el canal en memoria (Sink) para conectar el POST con el STREAM
    private final Sinks.Many<SensorReading> sink = Sinks.many().multicast().onBackpressureBuffer();

    public SensorController(SensorService sensorService){
        this.sensorService = sensorService;
    }

    // Crear una nueva lectura de sensor y enviarla al Stream
    @PostMapping
    public Mono<SensorReading> createReading(@RequestBody SensorReading sensorReading){
        if(sensorReading.getTimestamp() == null){
            sensorReading.setTimestamp(Instant.now());
        }

        // Guarda en la base de datos y, cuando termine, envía el dato al stream en vivo
        return sensorService.save(sensorReading)
                .doOnNext(savedReading -> sink.tryEmitNext(savedReading));
    }

    // Devuelve todas las lecturas almacenadas
    @GetMapping
    public Flux<SensorReading> getAllReadings(){
        return sensorService.getAll();
    }

    // Stream de lecturas en tiempo real usando SSE (¡Ya no se va a cerrar!)
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<SensorReading> streamReadings(){
        // Usamos el sink para mantener la pestaña de Bruno escuchando infinitamente
        return sink.asFlux();
    }

    // Devuelve el promedio de temperatura calculado de forma síncrona
    @GetMapping("/average")
    public Mono<Double> getAverageTemperature(){
        return sensorService.calculateAverageAsync();
    }

    // ============================================================================
    // ENDPOINT 1: Promedio de temperatura POR SENSOR ESPECÍFICO
    // ============================================================================
    /**
     * GET /api/sensors/{id}/average
     *
     * Calcula el promedio de temperatura SOLO para un sensor específico.
     * - Recibe el ID del sensor como parámetro en la URL (ejemplo: /api/sensors/sensor-01/average)
     * - Filtra las lecturas que correspondan solo a ese sensor
     * - Calcula el promedio de sus temperaturas
     * - Simula una operación asíncrona (1.5 segundos de retardo)
     * - Se ejecuta sin bloquear el event-loop (usando Scheduler)
     *
     * @param sensorId - Identificador del sensor (ejemplo: "sensor-01")
     * @return Mono<Double> - El promedio de temperatura del sensor
     */
    @GetMapping("/{id}/average")
    public Mono<Double> getAverageTemperatureBySensor(@PathVariable String id){
        // Llama al service que filtra por ID y calcula el promedio de forma reactiva
        return sensorService.calculateAverageByIdAsync(id);
    }

    // ============================================================================
    // ENDPOINT 2: Generador automático de lecturas (Simulador de sensores)
    // ============================================================================
    /**
     * GET /api/sensors/generate
     *
     * Genera lecturas automáticas de sensores durante 10 segundos.
     * - Emite una lectura cada segundo
     * - Alterna entre 4 sensores diferentes (sensor-01 a sensor-04)
     * - Simula temperaturas realistas (entre 15°C y 30°C)
     * - Las lecturas se emiten directamente al stream reactivo existente
     * - Se ejecuta sin bloquear (usando Flux.interval y Scheduler)
     *
     * @return Mono<String> - Mensaje indicando que la generación se completó
     */
    @GetMapping("/generate")
    public Mono<String> generateSensorReadings(){
        // Llama al service que genera 10 lecturas automáticamente en 10 segundos
        return sensorService.generateDummyReadings();
    }
}