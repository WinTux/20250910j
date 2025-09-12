package com.wintux._j.Topologia;

import com.wintux.j20250901.DTO.Usuario;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Printed;
import org.apache.kafka.streams.kstream.Produced;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

@Component
public class MiSegundoStreamTopology {
    public static String MENSAJE = "jsonTopic";
    public static String OUTPUT_MENSAJE = "output-jsonTopic";
    public final Logger logger = LoggerFactory.getLogger(MiSegundoStreamTopology.class);
    @Autowired
    public void procesar(StreamsBuilder streamBuilder){
        logger.info("Ejecutando 'procesar' para objetos JSON");
        KStream<String, Usuario> mensajeStream
                = streamBuilder
                .stream(MENSAJE, Consumed.with(Serdes.String(), new JsonSerde<>(Usuario.class)));
        //Mostramos el mensaje original
        mensajeStream.print(Printed.<String,Usuario>toSysOut().withLabel("original"));
        KStream<String,Usuario> mensajeModificadoStream =
                mensajeStream.mapValues((llave,valor)->
                        new Usuario(
                                valor.getId(),
                                valor.getNombre().toUpperCase(),
                                valor.getApellido().toUpperCase())
                );
        //MNostramos el mensaje modificado
        mensajeModificadoStream.print(Printed.<String,Usuario>toSysOut().withLabel("modificado"));
        mensajeModificadoStream
                .to(OUTPUT_MENSAJE, Produced.with(Serdes.String(), new JsonSerde<>(Usuario.class)));
    }
}
