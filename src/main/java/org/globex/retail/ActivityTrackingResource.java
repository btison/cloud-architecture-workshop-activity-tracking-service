package org.globex.retail;

import io.smallrye.mutiny.Uni;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.everit.json.schema.ValidationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Path("/track")
public class ActivityTrackingResource {

    private static final Logger log = LoggerFactory.getLogger(ActivityTrackingResource.class);

    @Inject
    JsonSchemaValidator validator;

    @Inject
    KafkaService kafkaService;

    @POST
    @Path("/")
    @Consumes(MediaType.APPLICATION_JSON)
    public Uni<Response> trackUserActivity(String payload) {
        return Uni.createFrom().item(() -> payload).onItem().invoke(p -> validator.validate(p))
                .onItem().invoke(p -> kafkaService.emit(p))
                .onItem().transform(p -> Response.status(200).build())
                .onFailure().recoverWithItem(throwable -> {
                    if (throwable instanceof ValidationException) {
                        log.error("Exception validating payload", throwable);
                        return Response.status(400, "Payload validation error").build();
                    } else {
                        log.error("Exception when processing payload", throwable);
                        return Response.status(500, "Processing error").build();
                    }
                });
    }

}
