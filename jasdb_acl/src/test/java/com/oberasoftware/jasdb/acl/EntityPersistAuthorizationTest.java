package com.oberasoftware.jasdb.acl;

import com.oberasoftware.jasdb.api.security.AccessMode;
import com.oberasoftware.jasdb.core.SimpleEntity;
import com.oberasoftware.jasdb.engine.StorageService;
import org.springframework.aop.framework.Advised;

import static org.mockito.Mockito.verify;

public class EntityPersistAuthorizationTest extends AbstractAuthorizationTest {
    public EntityPersistAuthorizationTest() {
        super(AccessMode.WRITE, AccessMode.UPDATE);
    }

    @Override
    protected AuthorizationOperation getOperation() {
        return (service, user, password) -> {
            var context = createContext(user, password);
            var entity = new SimpleEntity();
            service.persistEntity(context, entity);
            var target = (StorageService) ((Advised) service).getTargetSource().getTarget();
            verify(target).persistEntity(context, entity);
        };
    }
}
