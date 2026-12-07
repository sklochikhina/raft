package ru.nsu.klochikhina.raft;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import ru.nsu.klochikhina.raft.dto.AddEntries;
import ru.nsu.klochikhina.raft.dto.AppendEntries;
import ru.nsu.klochikhina.raft.model.LogEntry;
import ru.nsu.klochikhina.raft.model.Put;
import ru.nsu.klochikhina.raft.service.NetworkService;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {"node.id=1", "server.port=8081"})
class RaftApplicationTests {

    @MockitoBean
    private NetworkService networkService;

    @Test
    void contextLoads() {
    }

    @Test
    void invalidJsonReturns422ForClientAnd400ForRaft(@Autowired WebApplicationContext context) throws Exception {
        var mvc = MockMvcBuilders.webAppContextSetup(context).build();
        mvc.perform(post("/query").contentType(MediaType.APPLICATION_JSON).content("{"))
                .andExpect(status().is(422))
                .andExpect(jsonPath("$.detail[0].loc[0]").value("body"))
                .andExpect(jsonPath("$.detail[0].type").value("value_error"));
        mvc.perform(post("/raft/append_entries").contentType(MediaType.APPLICATION_JSON).content("{"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void nestedDecimalKeepsPrecisionFromClientBodyThroughAppendEntries(@Autowired JsonMapper json) {
        var batch = json.readValue("""
                {"entries":[{"key":"balance","value":{"amount":0.12345678901234567890123456789}}]}
                """, AddEntries.class);
        var pair = batch.entries().getFirst();
        var entry = new LogEntry(1, 1, new Put(pair.key(), pair.value()));
        var rpc = new AppendEntries(1, 1, 0, 0, List.of(entry), 0);
        var received = json.readValue(json.writeValueAsBytes(rpc), AppendEntries.class);
        var put = assertInstanceOf(Put.class, received.entries().getFirst().command());
        assertEquals(new BigDecimal("0.12345678901234567890123456789"), put.value().get("amount").decimalValue());
    }

}
