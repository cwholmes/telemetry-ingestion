package com.pulsestream.sample;

import io.quarkus.test.junit.QuarkusTest;
import org.junit.jupiter.api.Test;

import static io.restassured.RestAssured.given;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;

@QuarkusTest
class OrderResourceTest {

    @Test
    void testHealthAndOrdersEndpoints() {
        given()
                .when().get("/q/health")
                .then()
                .statusCode(200)
                .body("status", is("UP"));

        given()
                .contentType("application/json")
                .body("{\"item\":\"edge-gateway\",\"amount\":99.5,\"customerEmail\":\"test@example.com\"}")
                .when().post("/api/orders")
                .then()
                .statusCode(200)
                .body("id", notNullValue())
                .body("status", is("CONFIRMED"));

        given()
                .when().get("/api/stats")
                .then()
                .statusCode(200)
                .body("pod", notNullValue());
    }
}
