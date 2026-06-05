package ec.edu.espe.sensoresbiblioteca;

import ec.edu.espe.sensoresbiblioteca.repository.SensorReadingRepository;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class SpringWebfluxApplication {

    public static void main(String[] args) {
        SpringApplication.run(SpringWebfluxApplication.class, args);
    }

    @Bean
    public SensorReadingRepository sensorReadingRepository(){
        return new SensorReadingRepository();
    }
}
