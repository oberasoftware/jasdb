package com.oberasoftware.jasdb.service;

import com.oberasoftware.jasdb.acl.AuthorizationServiceWrapper;
import com.oberasoftware.jasdb.acl.LocalCredentialsProvider;
import com.oberasoftware.jasdb.acl.SessionManagerImpl;
import com.oberasoftware.jasdb.acl.UserManagerImpl;
import com.oberasoftware.jasdb.rest.service.RestConfigurationLoader;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.EnableAspectJAutoProxy;
import org.springframework.context.annotation.Import;
import org.springframework.core.type.AnnotatedTypeMetadata;

@Configuration
@Conditional(SecurityConfiguration.Enabled.class)
@EnableAspectJAutoProxy
@Import({SessionManagerImpl.class, UserManagerImpl.class, LocalCredentialsProvider.class, AuthorizationServiceWrapper.class})
public class SecurityConfiguration {
    static class Enabled implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            return RestConfigurationLoader.requiresAuthentication(RestConfigurationLoader.load());
        }
    }
}
