/^        command:$/i\
        {{- with .Values.manager.oidcProviderArn }}\
        - --oidc-provider-arn={{ . }}\
        {{- end }}\
        {{- with .Values.manager.oidcProviderUrl }}\
        - --oidc-provider-url={{ . }}\
        {{- end }}\
        {{- with .Values.manager.iamPermissionsBoundaryArn }}\
        - --iam-permissions-boundary-arn={{ . }}\
        {{- end }}\
        {{- with .Values.manager.iamRolePath }}\
        - --iam-role-path={{ . }}\
        {{- end }}\
        {{- with .Values.manager.clusterName }}\
        - --cluster-name={{ . }}\
        {{- end }}\
        {{- if eq (toString .Values.manager.reconcileUnlabelled) "false" }}\
        - --reconcile-unlabelled=false\
        {{- end }}\
        {{- with .Values.manager.eksClusterName }}\
        - --eks-cluster-name={{ . }}\
        {{- end }}\
        {{- with .Values.manager.defaultTags }}\
        {{- $tags := list }}{{- range $key, $value := . }}{{- $tags = append $tags (printf "%s=%s" $key (toString $value)) }}{{- end }}\
        - --default-tags={{ join "," $tags }}\
        {{- end }}
