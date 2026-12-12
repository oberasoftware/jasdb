package com.oberasoftware.jasdb.rest.client;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import com.oberasoftware.jasdb.api.exceptions.ConfigurationException;
import com.oberasoftware.jasdb.api.exceptions.RestException;
import com.oberasoftware.jasdb.api.model.NodeInformation;
import com.oberasoftware.jasdb.api.security.UserSession;
import com.oberasoftware.jasdb.core.security.UserSessionImpl;
import com.oberasoftware.jasdb.rest.model.serializers.json.JsonRestResponseHandler;
import com.oberasoftware.jasdb.rest.model.streaming.OauthToken;
import nl.renarj.jasdb.remote.RemotingContext;
import nl.renarj.jasdb.remote.TokenConnector;
import nl.renarj.jasdb.remote.exceptions.RemoteException;

import java.util.Map;

/**
 * @author Renze de Vries
 */
public class OAuthConnector extends RemoteRestConnector implements TokenConnector {
    public OAuthConnector(NodeInformation nodeInformation) throws ConfigurationException {
        super(nodeInformation);
    }

    @Override
    public UserSession loadSession(String userName, String password) throws RemoteException {
        String form = "client_id=" + URLEncoder.encode(userName, StandardCharsets.UTF_8)
                + "&client_secret=" + URLEncoder.encode(password, StandardCharsets.UTF_8);
        ClientResponse response = doInternalRequest(new RemotingContext(true), "token", Map.of(), form.getBytes(StandardCharsets.UTF_8),
                REQUEST_MODE.POST, "application/x-www-form-urlencoded");
        try {
            OauthToken token = new JsonRestResponseHandler().deserialize(OauthToken.class, response.getEntityInputStream());

            return new UserSessionImpl(token.getSessionId(), token.getOauthToken(), null, null);
        } catch(RestException e) {
            throw new RemoteException("Unable to retrieve authentication token", e);
        } finally {
            response.close();
        }
    }
}
