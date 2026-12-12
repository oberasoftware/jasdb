package com.oberasoftware.jasdb.rest.service;

import com.oberasoftware.jasdb.api.engine.Configuration;
import com.oberasoftware.jasdb.api.engine.ConfigurationLoader;
import com.oberasoftware.jasdb.api.engine.RemoteService;
import com.oberasoftware.jasdb.api.exceptions.ConfigurationException;
import com.oberasoftware.jasdb.api.exceptions.JasDBException;
import com.oberasoftware.jasdb.core.locator.GridLocatorUtil;
import com.oberasoftware.jasdb.api.model.ServiceInformation;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.web.server.ConfigurableWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;

@Service
public class RestService implements RemoteService, WebServerFactoryCustomizer<ConfigurableWebServerFactory> {
    private static final Logger LOG = LoggerFactory.getLogger(RestService.class);

    private static final int DEFAULT_PORT = 7050;

    private ServiceInformation serviceInformation;

    private boolean oauthEnabled = false;

    private int portNr;

    private final ConfigurationLoader configurationLoader;
    
    @Autowired
    public RestService(ConfigurationLoader configurationLoader) throws ConfigurationException {
        this.configurationLoader = configurationLoader;
    }

    @PostConstruct
    public void init() throws ConfigurationException {
        Configuration configuration = configurationLoader.getConfiguration();

        oauthEnabled = RestConfigurationLoader.requiresAuthentication(configuration);
        portNr = getRestPort(configurationLoader);

        loadNodeData();
    }

    public boolean isOauthEnabled() {
        return oauthEnabled;
    }

    @Override
    public void customize(ConfigurableWebServerFactory factory) {
        int port = getRestPort(configurationLoader);
        LOG.info("Setting rest port to: {}", port);

        factory.setPort(port);
    }

    private int getRestPort(ConfigurationLoader configurationLoader) {
        try {
            LOG.info("Determining port");
            Configuration dbConfig = configurationLoader.getConfiguration();
            Configuration restConfig = dbConfig.getChildConfiguration(RestConfigurationLoader.REST_CONFIG_PATH);

            if(restConfig != null) {
                return restConfig.getAttribute("port", DEFAULT_PORT);
            } else {
                return DEFAULT_PORT;
            }
        } catch(ConfigurationException e) {
            LOG.info("Could not load configuration assuming default port: {}", DEFAULT_PORT);
            return DEFAULT_PORT;
        }
    }

    private void loadNodeData() throws ConfigurationException {
        try {
            String address = GridLocatorUtil.getPublicAddress().getHostAddress();

            Map<String, String> serviceProperties = new HashMap<>();
            serviceProperties.put("connectorType", "rest");
            serviceProperties.put("protocol", "http");
            serviceProperties.put("host", address);
            serviceProperties.put("port", "" + portNr);

            this.serviceInformation = new ServiceInformation("rest", serviceProperties);
        } catch(ConfigurationException e) {
            throw new ConfigurationException("Unable to load public endpoint information", e);
        }
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public ServiceInformation getServiceInformation() {
        return serviceInformation;
    }

    @Override
    public void startService() throws JasDBException {
	}
    
    @Override
    public void stopService() throws JasDBException {
	}
}
