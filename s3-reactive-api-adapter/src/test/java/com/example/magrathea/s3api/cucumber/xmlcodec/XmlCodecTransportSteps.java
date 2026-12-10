package com.example.magrathea.s3api.cucumber.xmlcodec;

import com.example.magrathea.s3api.config.JacksonXmlCodecConfig.JacksonXmlDecoder;
import com.example.magrathea.s3api.config.JacksonXmlCodecConfig.JacksonXmlEncoder;
import com.example.magrathea.s3api.dto.command.CorsConfigurationCommand;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.core.ResolvableType;
import org.springframework.http.MediaType;
import tools.jackson.dataformat.xml.XmlMapper;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class XmlCodecTransportSteps {
    private JacksonXmlEncoder encoder;
    private JacksonXmlDecoder decoder;
    private MediaType mediaType;

    @Given("the production Jackson XML encoder and decoder")
    public void productionCodecs() {
        encoder = new JacksonXmlEncoder(XmlMapper.builder());
        decoder = new JacksonXmlDecoder(XmlMapper.builder());
    }

    @When("WebFlux selects codecs for media type {string}")
    public void selectXml(String value) { mediaType = MediaType.parseMediaType(value); }

    @Then("neither structured XML codec claims a String body")
    public void stringUsesTextCodecs() {
        var type = ResolvableType.forClass(String.class);
        assertFalse(encoder.canEncode(type, mediaType), "XML encoder claims raw String");
        assertFalse(decoder.canDecode(type, mediaType), "XML decoder claims raw String");
    }

    @Then("both structured XML codecs still accept the CORS configuration record")
    public void structuredXmlStillSupported() {
        var type = ResolvableType.forClass(CorsConfigurationCommand.class);
        assertTrue(encoder.canEncode(type, mediaType));
        assertTrue(decoder.canDecode(type, mediaType));
    }
}
