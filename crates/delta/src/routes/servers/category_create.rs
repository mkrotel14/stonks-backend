use revolt_database::{
    Database, User, util::permissions::DatabasePermissionQuery, util::reference::Reference,
};
use revolt_models::v0;
use revolt_permissions::{ChannelPermission, calculate_server_permissions};
use revolt_result::{Result, create_error};
use rocket::{State, serde::json::Json};
use validator::Validate;

/// # Create Category
///
/// Append a new empty channel category to a server.
#[openapi(tag = "Server Information")]
#[post("/<server>/categories", data = "<data>")]
pub async fn create_server_category(
    db: &State<Database>,
    user: User,
    server: Reference<'_>,
    data: Json<v0::DataCreateServerCategory>,
) -> Result<Json<v0::Category>> {
    let data = data.into_inner();
    data.validate().map_err(|error| {
        create_error!(FailedValidation {
            error: error.to_string()
        })
    })?;

    let server = server.as_server(db).await?;
    let mut query = DatabasePermissionQuery::new(db, &user).server(&server);
    calculate_server_permissions(&mut query)
        .await
        .throw_if_lacking_channel_permission(ChannelPermission::ManageChannel)?;

    Ok(Json(server.create_category(db, data.name).await?.into()))
}

#[cfg(test)]
mod tests {
    use iso8601_timestamp::Timestamp;
    use revolt_database::{Member, MemberCompositeKey, PartialServer, Server, Session};
    use revolt_result::{Error, ErrorType};
    use rocket::{
        http::{ContentType, Header, Status},
        local::asynchronous::Client,
    };
    use ulid::Ulid;

    use super::*;

    #[rocket::async_test]
    async fn category_create_requires_manage_channel_on_the_server() {
        let db = Database::Reference(Default::default());
        let owner = User::default();
        let (server, _) = Server::create(&db, v0::DataCreateServer::default(), &owner, false)
            .await
            .unwrap();
        db.update_server(
            &server.id,
            &PartialServer {
                default_permissions: Some(ChannelPermission::ManageServer as i64),
                ..Default::default()
            },
            vec![],
        )
        .await
        .unwrap();
        let user = User {
            id: Ulid::new().to_string(),
            ..Default::default()
        };
        db.insert_user(&user).await.unwrap();
        db.insert_or_merge_member(&Member {
            id: MemberCompositeKey {
                server: server.id.clone(),
                user: user.id.clone(),
            },
            joined_at: Timestamp::now_utc(),
            nickname: None,
            pronouns: None,
            avatar: None,
            roles: vec![],
            timeout: None,
            can_publish: true,
            can_receive: true,
        })
        .await
        .unwrap();
        let session = Session {
            id: Ulid::new().to_string(),
            user_id: user.id,
            token: "category-test-session".into(),
            name: String::new(),
            last_seen: Timestamp::now_utc(),
            origin: None,
            subscription: None,
        };
        db.save_session(&session).await.unwrap();

        let (routes, _) = super::super::routes();
        let route = routes
            .into_iter()
            .find(|route| route.name.as_deref() == Some("create_server_category"))
            .unwrap();
        let client = Client::untracked(
            rocket::build()
                .manage(db.clone())
                .mount("/servers", vec![route]),
        )
        .await
        .unwrap();
        let path = format!("/servers/{}/categories", server.id);
        for (name, status) in [
            ("".into(), Status::BadRequest),
            ("é".repeat(33), Status::BadRequest),
            ("x".into(), Status::Forbidden),
            ("é".repeat(32), Status::Forbidden),
        ] {
            let response = client
                .post(path.as_str())
                .header(ContentType::JSON)
                .header(Header::new("x-session-token", session.token.clone()))
                .body(json!({ "name": name }).to_string())
                .dispatch()
                .await;
            assert_eq!(response.status(), status);
            let error = response.into_json::<Error>().await.unwrap().error_type;
            if status == Status::Forbidden {
                assert!(matches!(error, ErrorType::MissingPermission { permission }
                    if permission == ChannelPermission::ManageChannel.to_string()));
            } else {
                assert!(matches!(error, ErrorType::FailedValidation { .. }));
            }
        }
        assert!(
            db.fetch_server(&server.id)
                .await
                .unwrap()
                .categories
                .is_none()
        );
    }
}
