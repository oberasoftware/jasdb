package com.oberasoftware.jasdb.core.utils;

import com.oberasoftware.jasdb.api.exceptions.ConfigurationNotFoundException;
import com.oberasoftware.jasdb.api.exceptions.CoreConfigException;
import org.w3c.dom.Document;
import org.xml.sax.SAXException;
import org.xml.sax.helpers.DefaultHandler;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;

public class XMLReader {
    public static Document getDocument(String configFile) throws CoreConfigException {
        URL resource = Thread.currentThread().getContextClassLoader().getResource(configFile);
        if (resource == null) {
            throw new ConfigurationNotFoundException("Unable to find configuration on classpath");
        }

        try (InputStream input = resource.openStream()) {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newDefaultInstance();
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
            DocumentBuilder builder = factory.newDocumentBuilder();
            builder.setErrorHandler(new DefaultHandler());
            return builder.parse(input);
        } catch (ParserConfigurationException | SAXException e) {
            throw new CoreConfigException("Unable to parse the XML configuration", e);
        } catch (IOException e) {
            throw new CoreConfigException("Unable to read the XML configuration", e);
        }
    }
}
