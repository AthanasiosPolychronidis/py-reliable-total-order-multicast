from src.directory_service import create_directory_service
from src.user_node import create_user_node

def main():
    while True:
        print(
            "\nWhat would you like to create?\n"
            "  User Node (Enter 1)\n"
            "  Directory Service (Enter 2)\n"
            "  Exit (Enter 0)"
        )
        choice = input("> ").strip()

        if choice == "1":
            print("User Node created")
            create_user_node()
            break
        elif choice == "2":
            print("Directory Service created")
            create_directory_service()
            break
        elif choice == "0":
            print("Exiting program")
            break
        else:
            print("Invalid choice, please try again.")

if __name__ == '__main__':
    main()

