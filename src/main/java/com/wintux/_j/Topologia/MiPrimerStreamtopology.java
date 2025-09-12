package com.wintux._j.Topologia;

//import lombok.extern.slf4j.XSlf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Printed;
import org.apache.kafka.streams.kstream.Produced;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
//@XSlf4j
public class MiPrimerStreamtopology {
    private final Logger logger = LoggerFactory.getLogger(MiPrimerStreamtopology.class);
    public static String MENSAJE = "pruebita";
    public static String OUTPUT_MENSAJE = "output-mensaje";
    @Autowired
    public void procesar(StreamsBuilder streamBuilder){
        logger.info("Ejecutando 'procesar'");
        KStream<String,String> mensajeStream
                = streamBuilder
                .stream(MENSAJE, Consumed.with(Serdes.String(), Serdes.String()));
        mensajeStream.print(Printed.<String,String>toSysOut().withLabel("original"));
        KStream<String,String> mensajeModificadoStream =
                mensajeStream.mapValues((llave,valor)->valor.toUpperCase());
        mensajeModificadoStream
                .to(OUTPUT_MENSAJE, Produced.with(Serdes.String(), Serdes.String()));
    }
}
