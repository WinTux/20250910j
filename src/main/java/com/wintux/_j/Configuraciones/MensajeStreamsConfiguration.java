package com.wintux._j.Configuraciones;

import com.wintux._j.Topologia.MiPrimerStreamtopology;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class MensajeStreamsConfiguration {
    @Bean
    public NewTopic mensajeTopic(){
        return TopicBuilder.name(MiPrimerStreamtopology.MENSAJE)
                .partitions(3)
                .replicas(1)
                .build();
    }
    @Bean
    public NewTopic mensajeSalidaTopic(){
        return TopicBuilder.name(MiPrimerStreamtopology.OUTPUT_MENSAJE)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
