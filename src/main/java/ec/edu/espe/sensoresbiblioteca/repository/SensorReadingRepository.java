package ec.edu.espe.sensoresbiblioteca.repository;

import ec.edu.espe.sensoresbiblioteca.model.SensorReading;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

// @Repository indica a Spring que esta es una clase de acceso a datos (bean)
@Repository
public class SensorReadingRepository {

    private final List<SensorReading> storage = new CopyOnWriteArrayList<>();

    //Emite lecturas en timpo real
    private final Sinks.Many<SensorReading> sink = Sinks.many().multicast().onBackpressureBuffer();

    //Guarda una lectura y emite el stream
    public void save(SensorReading sensorReading){
        storage.add(sensorReading);
        sink.tryEmitNext(sensorReading);
    }

    //Devuelve todas las lecturas como un FLux
    public Flux<SensorReading> findAll(){
        return Flux.fromIterable(storage);
    }

    //Devuelve un stream de lecturas
    public Flux<SensorReading> streamAll(){
        return sink.asFlux();
    }

    // Filtra las lecturas por el ID del sensor
    public Flux<SensorReading> findById(String sensorId){
        return Flux.fromIterable(storage)
                .filter(reading -> reading.getId().equals(sensorId));
    }

    // Devuelve el Sink para que otros componentes puedan emitir lecturas directamente
    public Sinks.Many<SensorReading> getSink(){
        return sink;
    }
}

