package com.oberasoftware.jasdb.rest.service;

import com.oberasoftware.jasdb.api.engine.Configuration;
import com.oberasoftware.jasdb.api.exceptions.ConfigurationException;
import com.oberasoftware.jasdb.engine.JasDBConfigurationLoader;

public class RestConfigurationLoader {
    static final String REST_CONFIG_PATH = "/jasdb/Services/Remote[@service='rest']";

    public static boolean isEnabled() {
        Configuration rest = load().getChildConfiguration(REST_CONFIG_PATH);
        return rest != null && rest.getAttribute("Enabled", false);
    }

    public static boolean requiresAuthentication(Configuration config) {
        Configuration security = config.getChildConfiguration("/jasdb/Security");
        Configuration rest = config.getChildConfiguration(REST_CONFIG_PATH);
        return (security != null && security.getAttribute("Enabled", false))
                || (rest != null && rest.getAttribute("Enabled", false) && rest.getAttribute("oauth", false));
    }

    public static Configuration load() {
        try {
            return new JasDBConfigurationLoader().getConfiguration();
        } catch (ConfigurationException e) {
            throw new IllegalStateException("Unable to load JasDB configuration", e);
        }
    }
}
