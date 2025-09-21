package com.example.chat;

import java.util.Optional;
import java.util.Properties;

import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.common.errors.TimeoutException;

import com.example.chat.avro.ChatMessage;

import javafx.application.Application;
import javafx.application.Platform;
import javafx.event.ActionEvent;
import javafx.geometry.Insets;
import javafx.scene.Node;
import javafx.scene.Scene;
import javafx.scene.control.Alert;
import javafx.scene.control.ButtonBar;
import javafx.scene.control.ButtonType;
import javafx.scene.control.Dialog;
import javafx.scene.control.Label;
import javafx.scene.control.TextArea;
import javafx.scene.control.TextField;
import javafx.scene.image.Image;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.GridPane;
import javafx.scene.layout.HBox;
import javafx.stage.Stage;
import lombok.Builder;
import lombok.Getter;

public class ChatApp extends Application {

    private static final String DEFAULT_TOPIC = "javafx-chat";
    private static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String DEFAULT_SCHEMA_REGISTRY_URL = "http://localhost:8081";

    private KafkaClient kafkaClient;
    private TextArea messagesArea;
    private String username;

    @Getter
    @Builder
    public static class Settings {
        private String username;
        private String topic;
        private String bootstrapServers;
        private String schemaRegistryUrl;
    }

    @Override
    public void start(Stage stage) throws Exception {
        Scene scene = composeScene();
        stage.setScene(scene);

        // Setting beautiful app icons by https://www.flaticon.com/authors/uniconlabs
        Image icon32 = new Image(getClass().getResourceAsStream("/icons/chat-32.png"));
        Image icon64 = new Image(getClass().getResourceAsStream("/icons/chat-64.png"));
        stage.getIcons().add(icon32);
        stage.getIcons().add(icon64);

        stage.setTitle("JavaFX Kafka Chat");
        stage.show();

        // Prompt user for username and bootstrap servers before connecting
        Dialog<Settings> connectDialog = createConnectDialog();
        Optional<Settings> result = connectDialog.showAndWait();
        if (result.isEmpty()) {
            // user cancelled
            Platform.exit();
            return;
        }

        Settings settings = result.get();
        username = settings.getUsername();

        Properties props = new Properties();
        props.put("group.id", username);
        props.put("bootstrap.servers", settings.getBootstrapServers());
        props.put("schema.registry.url", settings.getSchemaRegistryUrl());

        kafkaClient = new KafkaClient(props, settings.getTopic(), this::onMessageReceived);
        try {
            kafkaClient.start();
        } catch (TimeoutException ex) {
            Alert alert = new Alert(Alert.AlertType.ERROR, "Timeout connecting to Kafka server.", ButtonType.OK);
            alert.showAndWait();
            exit();
            return;
        }

        TextField input = (TextField) scene.lookup("TextField");
        input.setOnAction(this::onInputSubmitted);
        input.requestFocus();

        stage.setOnCloseRequest(e -> exit());
    }

    private Scene composeScene() {
        messagesArea = new TextArea();
        messagesArea.setEditable(false);

        TextField input = new TextField();
        input.setPromptText("Type message and press Enter");

        HBox bottom = new HBox(8, input);
        bottom.setPadding(new Insets(8));

        input.prefWidthProperty().bind(bottom.widthProperty());

        BorderPane root = new BorderPane();
        root.setCenter(messagesArea);
        root.setBottom(bottom);

        return new Scene(root, 600, 400);
    }

    private Dialog<Settings> createConnectDialog() {
        Dialog<Settings> connectDialog = new Dialog<>();
        connectDialog.setTitle("Connect to Kafka");
        connectDialog.setHeaderText("Enter username and optional parameters");
        ButtonType connectButtonType = new ButtonType("Connect", ButtonBar.ButtonData.OK_DONE);
        connectDialog.getDialogPane().getButtonTypes().addAll(connectButtonType, ButtonType.CANCEL);

        GridPane grid = new GridPane();
        grid.setHgap(10);
        grid.setVgap(10);
        grid.setPadding(new Insets(20, 150, 10, 10));

        TextField usernameField = new TextField(System.getProperty("user.name"));
        usernameField.setPromptText("username");
        TextField topicField = new TextField(DEFAULT_TOPIC);
        topicField.setPromptText(DEFAULT_TOPIC);
        TextField bootstrapField = new TextField(DEFAULT_BOOTSTRAP_SERVERS);
        bootstrapField.setPromptText(DEFAULT_BOOTSTRAP_SERVERS);
        TextField schemaRegistryField = new TextField(DEFAULT_SCHEMA_REGISTRY_URL);
        bootstrapField.setPromptText(DEFAULT_SCHEMA_REGISTRY_URL);

        grid.add(new Label("Username:"), 0, 0);
        grid.add(usernameField, 1, 0);
        grid.add(new Label("Topic:"), 0, 1);
        grid.add(topicField, 1, 1);
        grid.add(new Label("Bootstrap servers:"), 0, 2);
        grid.add(bootstrapField, 1, 2);
        grid.add(new Label("Schema Re2istry URL:"), 0, 3);
        grid.add(schemaRegistryField, 1, 3);

        Node connectButton = connectDialog.getDialogPane().lookupButton(connectButtonType);
        usernameField.textProperty().addListener((obs, oldV, newV) -> connectButton.setDisable(newV.trim().isEmpty()));

        connectDialog.getDialogPane().setContent(grid);
        Platform.runLater(usernameField::requestFocus);
        connectDialog.setResultConverter(dialogButton -> {
            if (dialogButton == connectButtonType) {
                
                return Settings.builder()
                    .username(usernameField.getText().trim())
                    .topic(StringUtils.defaultIfEmpty(topicField.getText().trim(), DEFAULT_TOPIC))
                    .bootstrapServers(StringUtils.defaultIfEmpty(bootstrapField.getText().trim(), DEFAULT_BOOTSTRAP_SERVERS))
                    .schemaRegistryUrl(StringUtils.defaultIfEmpty(schemaRegistryField.getText().trim(), DEFAULT_SCHEMA_REGISTRY_URL))
                    .build();
            }
            return null;
        });

        return connectDialog;
    }


    private void onMessageReceived(ChatMessage msg) {
        Platform.runLater(() -> {
            String name = StringUtils.isBlank(msg.getSender()) ? "?"
                : msg.getSender().equals(username) ? "You" : msg.getSender();
            String text = msg.getText() == null ? "" : msg.getText();
            messagesArea.appendText(String.format("%s: %s%n", name, text));
        });
    }

    private void onInputSubmitted(ActionEvent event) {
        Platform.runLater(() -> {
            // send message when user presses Enter in the input field
            TextField input = (TextField) event.getSource();
            String text = input.getText();
            if (kafkaClient != null && text != null && !text.trim().isEmpty()) {
                kafkaClient.send(username, text.trim());
                input.clear();
            }
        });
    }

    private void exit() {
        kafkaClient.shutdown();
        Platform.exit();
    }

    public static void main(String[] args) {
        launch(args);
    }
}
