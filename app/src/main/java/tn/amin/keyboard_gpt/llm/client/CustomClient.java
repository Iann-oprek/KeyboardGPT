package tn.amin.keyboard_gpt.llm.client;

import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;
import org.reactivestreams.Publisher;

import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.stream.Collectors;

import tn.amin.keyboard_gpt.MainHook;
import tn.amin.keyboard_gpt.llm.LanguageModel;
import tn.amin.keyboard_gpt.llm.LanguageModelField;
import tn.amin.keyboard_gpt.llm.publisher.ExceptionPublisher;
import tn.amin.keyboard_gpt.llm.publisher.InternetRequestPublisher;

public class CustomClient extends LanguageModelClient {

    @Override
    public Publisher<String> submitPrompt(String prompt, String systemMessage) {
        if (getApiKey() == null || getApiKey().isEmpty()) {
            return LanguageModelClient.MISSING_API_KEY_PUBLISHER;
        }

        String baseUrl = getBaseUrl();
        if (baseUrl == null || baseUrl.isEmpty()) {
            MainHook.log("Custom: base url not set, falling back to missing api key message");
            return LanguageModelClient.MISSING_API_KEY_PUBLISHER;
        }

        if (systemMessage == null) {
            systemMessage = getDefaultSystemMessage();
        }

        HttpURLConnection con;
        try {
            con = (HttpURLConnection) new URL(baseUrl + "/chat/completions").openConnection();
            con.setRequestMethod("POST");
            con.setRequestProperty("Content-Type", "application/json");
            con.setRequestProperty("Accept", "application/json");
            if (!getApiKey().isEmpty()) {
                con.setRequestProperty("Authorization", "Bearer " + getApiKey());
            }

            JSONArray messagesJson = new JSONArray();
            messagesJson.put(new JSONObject()
                    .accumulate("role", "system")
                    .accumulate("content", systemMessage));
            messagesJson.put(new JSONObject()
                    .accumulate("role", "user")
                    .accumulate("content", prompt));
            JSONObject rootJson = new JSONObject();
            rootJson.put("model", getSubModel());
            rootJson.put("messages", messagesJson);
            rootJson.put("stream", false);
            rootJson.put("max_tokens", getIntField(LanguageModelField.MaxTokens));
            rootJson.put("temperature", getDoubleField(LanguageModelField.Temperature));
            rootJson.put("top_p", getDoubleField(LanguageModelField.TopP));

            InternetRequestPublisher publisher = new InternetRequestPublisher(
                    (s, reader) -> {
                        String response = reader.lines().collect(Collectors.joining(""));
                        JSONObject responseJson = new JSONObject(response);
                        if (responseJson.has("error")) {
                            JSONObject errorJson = responseJson.getJSONObject("error");
                            String message = errorJson.optString("message", response);
                            String type = errorJson.optString("type", "");
                            throw new IllegalArgumentException("(" + type + ") " + message);
                        }
                        if (!responseJson.has("choices") || responseJson.getJSONArray("choices").length() == 0) {
                            throw new JSONException("no \"choices\" attribute found");
                        }
                        JSONObject choice = responseJson.getJSONArray("choices")
                                .getJSONObject(0).optJSONObject("message");
                        if (choice == null || !choice.has("content") || choice.isNull("content")) {
                            throw new JSONException("empty or missing message.content");
                        }
                        s.onNext(choice.getString("content"));
                    },
                    (s, reader) -> {
                        String response = reader.lines().collect(Collectors.joining(""));
                        JSONObject responseJson;
                        try {
                            responseJson = new JSONObject(response);
                        } catch (JSONException e) {
                            throw new IllegalArgumentException("Invalid JSON response: " + response);
                        }
                        if (responseJson.has("error")) {
                            JSONObject errorJson = responseJson.getJSONObject("error");
                            String message = errorJson.optString("message", response);
                            String type = errorJson.optString("type", "");
                            throw new IllegalArgumentException("(" + type + ") " + message);
                        }
                        throw new IllegalArgumentException(response);
                    });
            InputStream inputStream = sendRequest(con, rootJson.toString(), publisher);
            publisher.setInputStream(inputStream);
            return publisher;
        } catch (Throwable t) {
            return new ExceptionPublisher(t);
        }
    }

    @Override
    public LanguageModel getLanguageModel() {
        return LanguageModel.Custom;
    }
}