package com.oberasoftware.jasdb.engine;

import com.oberasoftware.jasdb.api.engine.Configuration;
import com.oberasoftware.jasdb.api.engine.ConfigurationLoader;
import com.oberasoftware.jasdb.api.exceptions.ConfigurationException;
import com.oberasoftware.jasdb.api.exceptions.CoreConfigException;
import com.oberasoftware.jasdb.core.utils.StringUtils;
import com.oberasoftware.jasdb.core.utils.configuration.XMLConfiguration;
import com.oberasoftware.jasdb.api.exceptions.ConfigurationNotFoundException;
import org.springframework.stereotype.Component;

/**
 * @author Renze de Vries
 */
@Component
public class JasDBConfigurationLoader implements ConfigurationLoader {
    private static final String FALLBACK_JASDB_XML = "default-jasdb.xml";
    private static final String JASDB_CONFIG = "jasdb.xml";

    private Configuration configuration;

    public JasDBConfigurationLoader() throws ConfigurationException {
        String override = System.getProperty("jasdb-config");
        try {
            if (StringUtils.stringNotEmpty(override)) {
                configuration = XMLConfiguration.loadConfiguration(override);
            } else {
                try {
                    configuration = XMLConfiguration.loadConfiguration(JASDB_CONFIG);
                } catch (ConfigurationNotFoundException e) {
                    configuration = XMLConfiguration.loadConfiguration(FALLBACK_JASDB_XML);
                }
            }
        } catch (CoreConfigException e) {
            throw new ConfigurationException("Unable to load JasDB configuration", e);
        }
    }

    @Override
    public Configuration getConfiguration() throws ConfigurationException {
        return configuration;
    }
}
