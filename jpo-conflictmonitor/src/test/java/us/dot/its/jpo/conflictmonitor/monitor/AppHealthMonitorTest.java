package us.dot.its.jpo.conflictmonitor.monitor;

import java.util.concurrent.ConcurrentHashMap;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import us.dot.its.jpo.conflictmonitor.monitor.algorithms.StreamsTopology;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Unit tests for {@link AppHealthMonitor}
 */
@ExtendWith(MockitoExtension.class)
public class AppHealthMonitorTest {

    @Mock
    MonitorServiceController monitorServiceController;

    MockMvc mockMvc;

    @BeforeEach
    public void setup() {
        var appHealthMonitor = new AppHealthMonitor();
        appHealthMonitor.setMonitorServiceController(monitorServiceController);
        // Standalone setup because AppHealthMonitor is excluded from the test profiles
        mockMvc = MockMvcBuilders.standaloneSetup(appHealthMonitor).build();
    }

    @Test
    public void testErrorHandler() throws Exception {
        when(monitorServiceController.getAlgoMap()).thenReturn(new ConcurrentHashMap<String, StreamsTopology>());

        mockMvc.perform(get("/health/streams/{name}", "missing"))
                .andExpect(status().isInternalServerError())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(content().json("{\"error\": \"The streams map doesn't contain an object named missing\"}"));
    }
}
