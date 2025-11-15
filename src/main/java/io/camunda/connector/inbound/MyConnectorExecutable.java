package io.camunda.connector.inbound;

import io.camunda.connector.api.annotation.InboundConnector;
import io.camunda.connector.api.inbound.CorrelationRequest;
import io.camunda.connector.api.inbound.InboundConnectorContext;
import io.camunda.connector.api.inbound.InboundConnectorExecutable;
import io.camunda.connector.generator.java.annotation.ElementTemplate;
import io.camunda.connector.inbound.subscription.WatchServiceSubscription;
import io.camunda.connector.inbound.subscription.WatchServiceSubscriptionEvent;

import com.prowidesoftware.swift.model.field.Field;
import com.prowidesoftware.swift.model.field.Field20;
import com.prowidesoftware.swift.model.field.Field32A;
import com.prowidesoftware.swift.model.mt.mt1xx.MT103;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;

import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.HashMap;
import java.util.Map;

@InboundConnector(name = "MT103 File watch Connector", type = "io.camunda:filewatch-mt103:1")
@ElementTemplate(
        id = "io.camunda.connector.mt103.v1",
        name = "File Watch Connector for MT103 messages",
        version = 1,
        description = "File Watch Connector for MT103 messages",
        icon = "icon.svg",
        documentationRef = "https://docs.camunda.io/docs/components/connectors/out-of-the-box-connectors/available-connectors-overview/",
        propertyGroups = {
                @ElementTemplate.PropertyGroup(id = "properties", label = "Properties"),
        },
        inputDataClass = MyConnectorProperties.class)
public class MyConnectorExecutable implements InboundConnectorExecutable<InboundConnectorContext> {

  private WatchServiceSubscription subscription;

  private InboundConnectorContext context;

  @Override
  public void activate(InboundConnectorContext connectorContext) {
    this.context = connectorContext;
    var props = connectorContext.bindProperties(MyConnectorProperties.class);
    subscription = new WatchServiceSubscription(props.getEventToMonitor(), props.getDirectory(),  props.getPollingInterval(), rawEvent -> {
        try {
            onEvent(rawEvent);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    });
  }

  private void onEvent(WatchServiceSubscriptionEvent rawEvent) throws IOException {

    var dataToPass = getMt103Details(rawEvent);
    var allVar =(Map<String, String>)rawEvent.getVariables();
    dataToPass.put("fileName",allVar.get("fileName"));
    dataToPass.put("directory",allVar.get("directory"));
    var correlationRequest =CorrelationRequest.builder().variables(dataToPass);
    context.correlate(correlationRequest.build());
  }

  private static HashMap<String, Object> getMt103Details(WatchServiceSubscriptionEvent rawEvent) throws IOException {
    String path = rawEvent.getDirectory()+"/"+ rawEvent.getFileName();
    String content = new String(Files.readAllBytes(Path.of(path)));

    MT103 mt = MT103.parse(content);
    /** Print header information*/
    System.out.println("Sender: " + mt.getSender());
    System.out.println("Receiver: " + mt.getReceiver());

    /** Print details of a specific fields*/
    Field20 ref = mt.getField20();
    System.out.println(Field.getLabel(ref.getName(), mt.getMessageType(), null) + ": " + ref.getComponent(Field20.REFERENCE));

    Field32A f = mt.getField32A();
    SimpleDateFormat sdf = new SimpleDateFormat("yyyy/MM/dd");
    System.out.println("Value Date: " + sdf.format(f.getDateAsCalendar().getTime()));
    var amt = f.getCurrency() + " " + f.getAmount();
    System.out.println("Amount: " + amt);

    var dataToPass = new HashMap<String, Object>(Map.of("sender",mt.getSender(),"receiver", mt.getReceiver(),"amount", amt,"referenceNumber",ref.getComponent(Field20.REFERENCE)));
    return dataToPass;
  }

  @Override
  public void deactivate() {
    subscription.stop();
  }
}
