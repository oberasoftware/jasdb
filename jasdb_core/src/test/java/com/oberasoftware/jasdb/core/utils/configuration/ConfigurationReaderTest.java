package com.oberasoftware.jasdb.core.utils.configuration;

import com.oberasoftware.jasdb.api.engine.Configuration;
import com.oberasoftware.jasdb.api.exceptions.ConfigurationNotFoundException;
import com.oberasoftware.jasdb.api.exceptions.CoreConfigException;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;

public class ConfigurationReaderTest {
    @Test
    public void rejectsDocumentTypes() {
        assertThrows(CoreConfigException.class, () -> XMLConfiguration.loadConfiguration("doctype-config.xml"));
    }

    @Test
    public void distinguishesMissingConfiguration() {
        assertThrows(ConfigurationNotFoundException.class, () -> XMLConfiguration.loadConfiguration("absent-config.xml"));
    }

	@Test
	public void testReadConfiguration() throws Exception {
		Configuration config = XMLConfiguration.loadConfiguration("some_config.xml");
		assertNotNull(config);
		
		List<Configuration> configs = config.getChildConfigurations("/pojodb/datastore/subchild[@myattr='test']");
		assertNotNull(configs);
		assertEquals("There should only be one config element found", 1, configs.size());
		
		Configuration foundConfig = config.getChildConfiguration("/pojodb/datastore/subchild[@myattr='test']");
		assertNotNull(foundConfig);
		
		String attr = foundConfig.getAttribute("myattr");
		assertEquals("Attribute value should be 'test'", "test", attr);
	}
}
