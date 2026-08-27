package io.github.thuantran161.taskflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.xpath.XPathFactory;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;

final class ModuleBoundariesTest {
    private static final Path ROOT = Path.of(System.getProperty("basedir")).getParent();
    private static final Set<String> ADAPTERS = Set.of("taskflow-core", "taskflow-redis");

    // Maven rejects cycles. Also reject one-way coupling between independently deployed roles.
    @Test
    void productionModulesOnlyUseTheirDeclaredUpstreamModules() throws Exception {
        var allowed = Map.of(
                "core", Set.<String>of(),
                "redis", Set.of("taskflow-core"),
                "sdk", ADAPTERS,
                "worker", ADAPTERS,
                "scheduler", ADAPTERS,
                "server", ADAPTERS,
                "examples", Set.of("taskflow-core", "taskflow-sdk", "taskflow-worker"));
        var xpath = XPathFactory.newInstance().newXPath();
        for (var entry : allowed.entrySet()) {
            var pom = readPom(entry.getKey());
            var dependencies = xpath.evaluateExpression(
                    "/project/dependencies/dependency[groupId='io.github.thuantran161.taskflow']/artifactId",
                    pom, javax.xml.xpath.XPathNodes.class);
            for (var dependency : dependencies) {
                String artifact = dependency.getTextContent().strip();
                assertTrue(entry.getValue().contains(artifact),
                        () -> "Forbidden dependency: " + entry.getKey() + " -> " + artifact);
            }
        }
    }

    @Test
    void verificationModuleHasNoRuntimeDependencies() throws Exception {
        var xpath = XPathFactory.newInstance().newXPath();
        var count = xpath.evaluate("count(/project/dependencies/dependency[not(scope='test')])",
                readPom("tests"));
        assertEquals("0", count, "Keep the verification harness test-scoped");
    }

    private static Document readPom(String module) throws Exception {
        var factory = DocumentBuilderFactory.newInstance();
        factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
        return factory.newDocumentBuilder().parse(ROOT.resolve("taskflow-" + module + "/pom.xml").toFile());
    }
}
