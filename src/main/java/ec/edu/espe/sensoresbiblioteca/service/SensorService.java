package ec.edu.espe.sensoresbiblioteca.service;

import ec.edu.espe.sensoresbiblioteca.model.SensorReading;
import ec.edu.espe.sensoresbiblioteca.repository.SensorReadingRepository;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Instant;
import java.util.Random;

@Service
public class SensorService {
    //Iyectar el repositorio por el constructor
    private final SensorReadingRepository sensorReadingRepository;

    public SensorService(SensorReadingRepository sensorReadingRepository){
        this.sensorReadingRepository = sensorReadingRepository;
    }

    //Guardar un lectura y devolver Mono con la lectura guardada
    public Mono<SensorReading> save(SensorReading sensorReading){
        sensorReadingRepository.save(sensorReading);
        return  Mono.just(sensorReading);
    }

    //Devolver todas las lecturas con un Flux
    public Flux<SensorReading> getAll(){
        return  sensorReadingRepository.findAll();
    }

    //Devolver el stream en tiempo real de las lecturas
    public Flux<SensorReading> streamAll(){
        return  sensorReadingRepository.streamAll();
    }

    //Calcular el promedio de temperaturas de forma asincrona
    public Mono<Double> calculateAverageAsync(){
        return sensorReadingRepository.findAll()
                .map(SensorReading::getTemperature)
                .collectList()
                .flatMap(list -> Mono.fromCallable(() -> {
                    Thread.sleep(3000);

                    //calular el promedio
                    return list.stream()
                            .mapToDouble(Double::doubleValue)
                            .average()
                            .orElse(Double.NaN);
                }))
                .subscribeOn(Schedulers.boundedElastic());
    }

    //Calcula el promedio de temperatura SOLO para un sensor específico,
    // simulando una operación asíncrona con un retardo.
    public Mono<Double> calculateAverageByIdAsync(String sensorId){
        // Filtra lecturas solo de este sensor, extrae temperaturas y calcula promedio
        return sensorReadingRepository.findById(sensorId)
                .map(SensorReading::getTemperature)  // Extrae solo las temperaturas
                .collectList()  // Agrupa todas las temperaturas en una lista
                .flatMap(list -> Mono.fromCallable(() -> {
                    // Simulamos una operación lenta (1-2 segundos)
                    Thread.sleep(1500);

                    // Calcula el promedio de las temperaturas
                    return list.stream()
                            .mapToDouble(Double::doubleValue)
                            .average()
                            .orElse(Double.NaN);  // Si no hay lecturas, retorna NaN
                }))
                // Ejecutamos esta operación bloqueante en un scheduler independiente
                // para no bloquear el event-loop principal
                .subscribeOn(Schedulers.boundedElastic());
    }

    // Genera lecturas falsas de sensores automáticamente durante 10 segundos,
    // emitiendo una lectura cada segundo al stream reactivo.
    public Mono<String> generateDummyReadings(){
        Random random = new Random();
        String[] sensorIds = {"sensor-01", "sensor-02", "sensor-03", "sensor-04"};

        // Genera 10 lecturas (una cada segundo durante 10 segundos)
        return Flux.interval(java.time.Duration.ofSeconds(1))
                .take(10)
                .doOnNext(index -> {
                    // Por cada emisión, creamos una lectura ficticia
                    String randomSensorId = sensorIds[(int) (index % sensorIds.length)];
                    double randomTemperature = 15.0 + (random.nextDouble() * 15.0);
                    
                    SensorReading dummyReading = new SensorReading(
                            randomSensorId,
                            randomTemperature,
                            Instant.now()
                    );
                    
                    // Guarda la lectura en el repositorio (automáticamente se emite por el sink)
                    sensorReadingRepository.save(dummyReading);
                })
                // Ejecutamos en scheduler separado para no bloquear
                .subscribeOn(Schedulers.boundedElastic())
                // Esperamos a que terminen todas las emisiones
                .then(Mono.just("✓ Generación de 10 lecturas completada exitosamente"));
    }
}


