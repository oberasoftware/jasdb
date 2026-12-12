package com.oberasoftware.jasdb.acl;

import com.oberasoftware.jasdb.engine.StorageService;
import com.oberasoftware.jasdb.engine.metadata.Constants;
import com.oberasoftware.jasdb.api.engine.Configuration;
import com.oberasoftware.jasdb.api.session.Entity;
import com.oberasoftware.jasdb.api.security.AccessMode;
import com.oberasoftware.jasdb.api.security.UserManager;
import com.oberasoftware.jasdb.core.context.RequestContext;
import com.oberasoftware.jasdb.api.engine.ConfigurationLoader;
import com.oberasoftware.jasdb.api.exceptions.ConfigurationException;
import jakarta.annotation.PostConstruct;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;


/**
 * @author Renze de Vries
 */
@Aspect
@Component
public class AuthorizationServiceWrapper {

    private static final String SECURITY_CONFIG = "/jasdb/Security";

    @Autowired
    private UserManager userManager;

    @Autowired
    private ConfigurationLoader configurationLoader;

    private boolean securityEnabled = false;

    @PostConstruct
    public void intialize() throws ConfigurationException {
        Configuration configuration = configurationLoader.getConfiguration();
        Configuration securityConfiguration = configuration.getChildConfiguration(SECURITY_CONFIG);

        this.securityEnabled = securityConfiguration != null && securityConfiguration.getAttribute("Enabled", false);
    }

    @Around("execution(* com.oberasoftware.jasdb.engine.StorageService.insertEntity(..)) && args(context, entity) && target(storageService)")
    public void insertEntity(ProceedingJoinPoint jp, RequestContext context, Entity entity, StorageService storageService) throws Throwable {
        if(securityEnabled) {
            userManager.authorize(context.getUserSession(), getObjectName(storageService), AccessMode.WRITE);
        }

        jp.proceed();
    }

    private String getObjectName(StorageService storageService) {
        return Constants.OBJECT_SEPARATOR + storageService.getInstanceId() + "/bags/" + storageService.getBagName();
    }

    @Around("execution(* com.oberasoftware.jasdb.engine.StorageService.removeEntity(..)) && args(context, entity) && target(storageService)")
    public void removeEntity(ProceedingJoinPoint jp, RequestContext context, Entity entity, StorageService storageService) throws Throwable {
        if(securityEnabled) {
            userManager.authorize(context.getUserSession(), getObjectName(storageService), AccessMode.DELETE);
        }

        jp.proceed();
    }

    @Around("execution(* com.oberasoftware.jasdb.engine.StorageService.removeEntity(..)) && args(context, internalId) && target(storageService)")
    public void removeEntity(ProceedingJoinPoint jp, RequestContext context, String internalId, StorageService storageService) throws Throwable {
        if(securityEnabled) {
            userManager.authorize(context.getUserSession(), getObjectName(storageService), AccessMode.DELETE);
        }

        jp.proceed();
    }

    @Around("(execution(* com.oberasoftware.jasdb.engine.StorageService.updateEntity(..))"
            + " || execution(* com.oberasoftware.jasdb.engine.StorageService.persistEntity(..))) && args(context, entity) && target(storageService)")
    public void updateEntity(ProceedingJoinPoint jp, RequestContext context, Entity entity, StorageService storageService) throws Throwable {
        if(securityEnabled) {
            userManager.authorize(context.getUserSession(), getObjectName(storageService), AccessMode.UPDATE);
        }

        jp.proceed();
    }

    @Around("execution(* com.oberasoftware.jasdb.engine.StorageService.getEntityById(..)) && args(context, id) && target(storageService)")
    public Object getEntityById(ProceedingJoinPoint jp, RequestContext context, String id, StorageService storageService) throws Throwable {
        return doReadCheck(context, storageService, jp);
    }

    @Around("execution(* com.oberasoftware.jasdb.engine.StorageService.getEntities(..)) && args(context) && target(storageService)")
    public Object getEntities(ProceedingJoinPoint jp, RequestContext context, StorageService storageService) throws Throwable {
        return doReadCheck(context, storageService, jp);
    }

    @Around("execution(* com.oberasoftware.jasdb.engine.StorageService.getEntities(..)) && args(context, max) && target(storageService)")
    public Object getEntities(ProceedingJoinPoint jp, RequestContext context, int max, StorageService storageService) throws Throwable {
        return doReadCheck(context, storageService, jp);
    }


    @Around("execution(* com.oberasoftware.jasdb.engine.StorageService.search(..)) && args(context,..) && target(storageService)")
    public Object search(ProceedingJoinPoint jp, RequestContext context, StorageService storageService) throws Throwable {
        return doReadCheck(context, storageService, jp);
    }

    private Object doReadCheck(RequestContext requestContext, StorageService storageService, ProceedingJoinPoint jp) throws Throwable {
        if(securityEnabled) {
            userManager.authorize(requestContext.getUserSession(), getObjectName(storageService), AccessMode.READ);
        }

        return jp.proceed();
    }
}
