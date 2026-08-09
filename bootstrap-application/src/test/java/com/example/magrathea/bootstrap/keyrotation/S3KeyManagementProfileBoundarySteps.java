package com.example.magrathea.bootstrap.keyrotation;

import com.example.magrathea.admin.application.port.AdminS3KeyManagementProvider;
import com.example.magrathea.bootstrap.S3KeyManagementAdminConfig;
import com.example.magrathea.s3api.security.LocalS3KeyManagementService;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

public class S3KeyManagementProfileBoundarySteps {

    private AnnotationConfigApplicationContext context;
    private String profile;

    @After
    public void closeContext() {
        if (context != null) {
            context.close();
        }
    }

    @Given("bootstrap key-management composition uses active profile {string}")
    public void bootstrapUsesActiveProfile(String profile) {
        this.profile = profile;
    }

    @When("local S3 security key management is configured")
    public void configureLocalS3KeyManagement() {
        context = new AnnotationConfigApplicationContext();
        context.getEnvironment().setActiveProfiles(profile);
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource(
            "key-management-profile-test", Map.of("s3.security.enabled", "true")));
        Path keyFile = Path.of("target/security-key-profile-boundary", profile,
            UUID.randomUUID() + ".key");
        context.registerBean(LocalS3KeyManagementService.class,
            () -> new LocalS3KeyManagementService(keyFile));
        context.register(S3KeyManagementAdminConfig.class);
        context.refresh();
    }

    @Then("the Admin local-key rotation provider is {string}")
    public void adminRotationProviderAvailability(String availability) {
        Map<String, AdminS3KeyManagementProvider> providers =
            context.getBeansOfType(AdminS3KeyManagementProvider.class);
        if ("available".equals(availability)) {
            assertThat(providers).hasSize(1);
            assertThat(providers.values().iterator().next().status().block()).isNotNull();
        } else {
            assertThat(availability).isEqualTo("absent");
            assertThat(providers).isEmpty();
        }
    }
}
