package com.oberasoftware.jasdb.engine;

import com.oberasoftware.jasdb.engine.metadata.BagMeta;
import com.oberasoftware.jasdb.engine.metadata.InstanceMeta;
import com.oberasoftware.jasdb.api.engine.Configuration;
import com.oberasoftware.jasdb.api.model.Bag;
import com.oberasoftware.jasdb.api.engine.MetadataStore;
import com.oberasoftware.jasdb.api.engine.ConfigurationLoader;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.PreDestroy;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.context.ApplicationContext;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.core.Is.is;
import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

/**
 * @author Renze de Vries
 */
@RunWith(MockitoJUnitRunner.class)
public class LocalStorageServiceFactoryImplTest {
    private static final String TEST_BAG_NAME = "bag1";
    private static final String TEST_INSTANCE = "default";
    private static final String NONEXISTING_BAG = "nonexistingBag";
    private static final String NONEXISTING_INSTANCE = "nonexistingInstance";

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Mock
    private Configuration configuration;

    @InjectMocks
    private LocalStorageServiceFactoryImpl storageServiceFactory;

    @Mock
    private MetadataStore metadataStore;

    @Mock
    private ApplicationContext applicationContext;

    @Mock
    private ConfigurationLoader configurationLoader;

    @Mock
    private StorageService storageService;

    @Mock
    private StorageService storageService2;

    private String jasdbHomeFolder;

    @Before
    public void setUp() throws Exception {
        jasdbHomeFolder = temporaryFolder.newFolder().toString();
        System.setProperty(HomeLocatorUtil.JASDB_HOME, jasdbHomeFolder);
        when(applicationContext.getBean(eq("LocalStorageService"), eq(TEST_INSTANCE), anyString())).thenReturn(storageService).thenReturn(storageService2);


        when(configurationLoader.getConfiguration()).thenReturn(configuration);


        when(metadataStore.containsInstance(TEST_INSTANCE)).thenReturn(true);
    }

    @After
    public void tearDown() throws Exception {
        storageServiceFactory.shutdownServiceFactory();
    }

    @Test
    public void testGetStorageService() throws Exception {
        when(metadataStore.containsBag(TEST_INSTANCE, TEST_BAG_NAME)).thenReturn(true);
        when(metadataStore.containsInstance(TEST_INSTANCE)).thenReturn(true);
        when(metadataStore.getInstance(TEST_INSTANCE)).thenReturn(new InstanceMeta(TEST_INSTANCE, jasdbHomeFolder));

        StorageService storageService = storageServiceFactory.getStorageService(TEST_INSTANCE, TEST_BAG_NAME);
        assertNotNull(storageService);
        assertThat(storageService, is(this.storageService));
        verify(storageService, times(1)).openService(eq(configuration));

        StorageService nonExistingStorageService = storageServiceFactory.getStorageService(TEST_INSTANCE, NONEXISTING_BAG);
        assertNull(nonExistingStorageService);

        nonExistingStorageService = storageServiceFactory.getStorageService(NONEXISTING_INSTANCE, NONEXISTING_BAG);
        assertNull(nonExistingStorageService);
    }

    @Test
    public void testGetOrCreateStorageService() throws Exception {
        when(metadataStore.getInstance(TEST_INSTANCE)).thenReturn(new InstanceMeta(TEST_INSTANCE, jasdbHomeFolder));
        when(metadataStore.containsBag(TEST_INSTANCE, TEST_BAG_NAME)).thenReturn(true);
        when(metadataStore.containsInstance(TEST_INSTANCE)).thenReturn(true);

        StorageService storageService = storageServiceFactory.getOrCreateStorageService(TEST_INSTANCE, TEST_BAG_NAME);
        assertNotNull(storageService);
        assertThat(storageService, is(storageService));
        verify(storageService, times(1)).openService(eq(configuration));


        StorageService newStorageservice = storageServiceFactory.getOrCreateStorageService(TEST_INSTANCE, NONEXISTING_BAG);
        assertNotNull(newStorageservice);
        assertThat(newStorageservice, is(storageService2));
        verify(newStorageservice, times(1)).openService(eq(configuration));

        ArgumentCaptor<BagMeta> bagMetaArgumentCaptor = ArgumentCaptor.forClass(BagMeta.class);
        verify(metadataStore, times(1)).addBag(bagMetaArgumentCaptor.capture());
        assertThat(bagMetaArgumentCaptor.getValue().getName(), is(NONEXISTING_BAG));

    }

    @Test
    public void failedOpenClosesPartiallyInitializedStorageService() throws Exception {
        when(metadataStore.getInstance(TEST_INSTANCE)).thenReturn(new InstanceMeta(TEST_INSTANCE, jasdbHomeFolder));
        when(metadataStore.containsBag(TEST_INSTANCE, TEST_BAG_NAME)).thenReturn(true);
        doThrow(new JasDBStorageException("injected coordinator recovery failure"))
                .when(storageService).openService(configuration);

        assertThrows(JasDBStorageException.class,
                () -> storageServiceFactory.getOrCreateStorageService(TEST_INSTANCE, TEST_BAG_NAME));

        verify(storageService).closeService();
    }

    @Test
    public void destroyCallbackClosesEveryStorageServiceAfterFailure() throws Exception {
        when(metadataStore.getInstance(TEST_INSTANCE)).thenReturn(new InstanceMeta(TEST_INSTANCE, jasdbHomeFolder));
        when(metadataStore.containsBag(TEST_INSTANCE, TEST_BAG_NAME)).thenReturn(true);
        storageServiceFactory.getOrCreateStorageService(TEST_INSTANCE, TEST_BAG_NAME);
        storageServiceFactory.getOrCreateStorageService(TEST_INSTANCE, "bag2");
        doThrow(new JasDBStorageException("injected close failure")).when(storageService).closeService();

        assertNotNull(LocalStorageServiceFactoryImpl.class
                .getMethod("shutdownServiceFactory")
                .getAnnotation(PreDestroy.class));
        assertThrows(JasDBStorageException.class, storageServiceFactory::shutdownServiceFactory);

        verify(storageService).closeService();
        verify(storageService2).closeService();
    }

    @Test(expected = JasDBStorageException.class)
    public void testNonExistingInstanceCreateStorageService() throws Exception {
        storageServiceFactory.getOrCreateStorageService(NONEXISTING_INSTANCE, NONEXISTING_BAG);
    }

    @Test
    public void testRemoveStorageService() throws Exception {
        when(metadataStore.containsBag(TEST_INSTANCE, TEST_BAG_NAME)).thenReturn(true);
        when(metadataStore.containsInstance(TEST_INSTANCE)).thenReturn(true);
        when(metadataStore.getInstance(TEST_INSTANCE)).thenReturn(new InstanceMeta(TEST_INSTANCE, jasdbHomeFolder));

        StorageService storageService = storageServiceFactory.getOrCreateStorageService(TEST_INSTANCE, TEST_BAG_NAME);
        assertNotNull(storageService);
        assertThat(storageService, is(storageService));
        verify(storageService, times(1)).openService(eq(configuration));

        storageServiceFactory.removeStorageService(TEST_INSTANCE, TEST_BAG_NAME);

        verify(storageService, times(1)).remove();
        verify(metadataStore, times(1)).removeBag(TEST_INSTANCE, TEST_BAG_NAME);

        when(metadataStore.containsBag(TEST_INSTANCE, TEST_BAG_NAME)).thenReturn(false);
        storageService = storageServiceFactory.getStorageService(TEST_INSTANCE, TEST_BAG_NAME);
        assertNull(storageService);
    }

    @Test
    public void testRemoveAllStorageServices() throws Exception {
        when(metadataStore.containsBag(TEST_INSTANCE, TEST_BAG_NAME)).thenReturn(true);
        when(metadataStore.containsInstance(TEST_INSTANCE)).thenReturn(true);
        when(metadataStore.getInstance(TEST_INSTANCE)).thenReturn(new InstanceMeta(TEST_INSTANCE, jasdbHomeFolder));

        BagMeta bag1Meta = new BagMeta(TEST_INSTANCE, TEST_BAG_NAME, new ArrayList<>());
        BagMeta bag2Meta = new BagMeta(TEST_INSTANCE, "bag2", new ArrayList<>());
        List<Bag> bags = new ArrayList<>();
        bags.add(bag1Meta);
        bags.add(bag2Meta);
        when(metadataStore.getBags(TEST_INSTANCE)).thenReturn(bags);

        StorageService storageService = storageServiceFactory.getOrCreateStorageService(TEST_INSTANCE, TEST_BAG_NAME);
        assertNotNull(storageService);
        assertThat(storageService, is(this.storageService));
        verify(storageService, times(1)).openService(eq(configuration));

        storageService = storageServiceFactory.getOrCreateStorageService(TEST_INSTANCE, "bag2");
        assertNotNull(storageService);
        assertThat(storageService, is(this.storageService2));
        verify(storageService, times(1)).openService(eq(configuration));

        storageServiceFactory.removeAllStorageService(TEST_INSTANCE);

        verify(this.storageService, times(1)).remove();
        verify(metadataStore, times(1)).removeBag(TEST_INSTANCE, TEST_BAG_NAME);
        verify(this.storageService2, times(1)).remove();
        verify(metadataStore, times(1)).removeBag(TEST_INSTANCE, "bag2");
    }
}
